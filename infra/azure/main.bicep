// AIS pipeline on a single Azure Spot VM running the docker compose stack.
// Deploy (resource-group scope):
//   az group create -n rg-ais -l swedencentral
//   az deployment group create -g rg-ais -f infra/azure/main.bicep \
//     -p sshPublicKey="$(cat ~/.ssh/id_ed25519.pub)" sshSourceCidr=<your-ip>/32 dnsLabel=<unique-label>
// See infra/doc.md ("Azure deployment") for the full runbook.

@description('Region. Spot capacity and price vary; swedencentral, northeurope and eastus are usually cheap.')
param location string = resourceGroup().location

@description('Base name for all resources.')
param name string = 'ais'

@description('VM size. 16 GB RAM is the floor for the full stack (Kafka, Spark, Airflow, Postgres, MinIO, Grafana).')
param vmSize string = 'Standard_E2as_v5'

@description('Run as a Spot VM (evictable, ~70-90% cheaper). Evicted VMs are deallocated and restarted by the Logic App.')
param useSpot bool = true

@description('Max price per hour in USD for Spot; -1 = never evict for price, only for capacity.')
param spotMaxPrice string = '-1'

param adminUsername string = 'azureuser'

@secure()
@description('SSH public key (contents of ~/.ssh/id_ed25519.pub).')
param sshPublicKey string

@description('CIDR allowed to SSH in, e.g. 203.0.113.7/32. Admin UIs (Kafka UI, MinIO, Airflow, pgAdmin) are reached only through SSH tunnels.')
param sshSourceCidr string

@description('DNS label: Grafana is served at https://<dnsLabel>.<location>.cloudapp.azure.com')
param dnsLabel string

@minValue(32)
param osDiskSizeGB int = 64

@description('Git repository cloned onto the VM.')
param repoUrl string = 'https://github.com/anas325/AIS.git'
param repoBranch string = 'master'

@description('Logic App that starts the VM again after a Spot eviction. Set false (or disable the Logic App) if you want to stop the VM on purpose.')
param enableAutoRestart bool = true

@description('Minutes between restart attempts after an eviction.')
@minValue(5)
param autoRestartIntervalMinutes int = 10

@description('Monthly budget in USD for the resource group; 0 = no budget. Needs alertEmail.')
param budgetAmount int = 40
param alertEmail string = ''
@description('First day of the budget period (yyyy-MM-01). Defaults to the current month.')
param budgetStartDate string = '${utcNow('yyyy-MM')}-01'

var cloudInit = replace(replace(replace(loadTextContent('cloud-init.yml'), '__REPO_URL__', repoUrl), '__REPO_BRANCH__', repoBranch), '__ADMIN_USER__', adminUsername)

// ------------------------------------------------------------------ network
resource nsg 'Microsoft.Network/networkSecurityGroups@2024-05-01' = {
  name: '${name}-nsg'
  location: location
  properties: {
    securityRules: [
      {
        name: 'ssh-from-admin'
        properties: {
          priority: 100
          direction: 'Inbound'
          access: 'Allow'
          protocol: 'Tcp'
          sourceAddressPrefix: sshSourceCidr
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRange: '22'
        }
      }
      {
        // 80 is only for the Let's Encrypt HTTP challenge and the redirect to 443 (Caddy).
        name: 'https-grafana'
        properties: {
          priority: 110
          direction: 'Inbound'
          access: 'Allow'
          protocol: 'Tcp'
          sourceAddressPrefix: 'Internet'
          sourcePortRange: '*'
          destinationAddressPrefix: '*'
          destinationPortRanges: [ '80', '443' ]
        }
      }
    ]
  }
}

resource vnet 'Microsoft.Network/virtualNetworks@2024-05-01' = {
  name: '${name}-vnet'
  location: location
  properties: {
    addressSpace: { addressPrefixes: [ '10.20.0.0/24' ] }
    subnets: [
      {
        name: 'default'
        properties: {
          addressPrefix: '10.20.0.0/26'
          networkSecurityGroup: { id: nsg.id }
        }
      }
    ]
  }
}

resource pip 'Microsoft.Network/publicIPAddresses@2024-05-01' = {
  name: '${name}-pip'
  location: location
  sku: { name: 'Standard' }
  properties: {
    publicIPAllocationMethod: 'Static'
    dnsSettings: { domainNameLabel: dnsLabel }
  }
}

resource nic 'Microsoft.Network/networkInterfaces@2024-05-01' = {
  name: '${name}-nic'
  location: location
  properties: {
    ipConfigurations: [
      {
        name: 'ipconfig1'
        properties: {
          subnet: { id: vnet.properties.subnets[0].id }
          privateIPAllocationMethod: 'Dynamic'
          publicIPAddress: { id: pip.id }
        }
      }
    ]
  }
}

// ------------------------------------------------------------------ VM
resource vm 'Microsoft.Compute/virtualMachines@2024-07-01' = {
  name: '${name}-vm'
  location: location
  properties: {
    hardwareProfile: { vmSize: vmSize }
    priority: useSpot ? 'Spot' : 'Regular'
    evictionPolicy: useSpot ? 'Deallocate' : null
    billingProfile: useSpot ? { maxPrice: json(spotMaxPrice) } : null
    osProfile: {
      computerName: '${name}-vm'
      adminUsername: adminUsername
      customData: base64(cloudInit)
      linuxConfiguration: {
        disablePasswordAuthentication: true
        ssh: {
          publicKeys: [
            {
              path: '/home/${adminUsername}/.ssh/authorized_keys'
              keyData: sshPublicKey
            }
          ]
        }
      }
    }
    storageProfile: {
      imageReference: {
        publisher: 'Canonical'
        offer: 'ubuntu-24_04-lts'
        sku: 'server'
        version: 'latest'
      }
      osDisk: {
        name: '${name}-osdisk'
        createOption: 'FromImage'
        diskSizeGB: osDiskSizeGB
        managedDisk: { storageAccountType: 'StandardSSD_LRS' }
        deleteOption: 'Delete'
      }
    }
    networkProfile: {
      networkInterfaces: [ { id: nic.id } ]
    }
    diagnosticsProfile: {
      bootDiagnostics: { enabled: true } // managed storage, free; gives the serial console
    }
  }
}

// ------------------------------------------- Spot eviction auto-restart
// A Consumption Logic App calls the ARM "start" action every few minutes. Starting a running VM
// is a no-op, so no state check is needed; when Spot capacity is short the call fails and the
// next run retries. Cost: ~4,300 runs/month x 2 actions, cents per month.
resource restarter 'Microsoft.Logic/workflows@2019-05-01' = if (enableAutoRestart) {
  name: '${name}-spot-restarter'
  location: location
  identity: { type: 'SystemAssigned' }
  properties: {
    state: 'Enabled'
    definition: {
      '$schema': 'https://schema.management.azure.com/providers/Microsoft.Logic/schemas/2016-06-01/workflowdefinition.json#'
      contentVersion: '1.0.0.0'
      triggers: {
        every_interval: {
          type: 'Recurrence'
          recurrence: {
            frequency: 'Minute'
            interval: autoRestartIntervalMinutes
          }
        }
      }
      actions: {
        start_vm: {
          type: 'Http'
          inputs: {
            method: 'POST'
            uri: '${environment().resourceManager}${substring(vm.id, 1)}/start?api-version=2024-07-01'
            authentication: {
              type: 'ManagedServiceIdentity'
              audience: environment().resourceManager
            }
          }
          runAfter: {}
        }
      }
    }
  }
}

// Virtual Machine Contributor on the VM only.
resource restarterRole 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (enableAutoRestart) {
  name: guid(vm.id, 'spot-restarter', '9980e02c-c2be-4d73-94e8-173b1dc7cf3c')
  scope: vm
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', '9980e02c-c2be-4d73-94e8-173b1dc7cf3c')
    principalId: restarter!.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

// ------------------------------------------------------------- budget
resource budget 'Microsoft.Consumption/budgets@2023-11-01' = if (budgetAmount > 0 && !empty(alertEmail)) {
  name: '${name}-monthly'
  properties: {
    category: 'Cost'
    amount: budgetAmount
    timeGrain: 'Monthly'
    timePeriod: { startDate: budgetStartDate }
    notifications: {
      actual80: {
        enabled: true
        operator: 'GreaterThanOrEqualTo'
        threshold: 80
        thresholdType: 'Actual'
        contactEmails: [ alertEmail ]
      }
      forecast100: {
        enabled: true
        operator: 'GreaterThanOrEqualTo'
        threshold: 100
        thresholdType: 'Forecasted'
        contactEmails: [ alertEmail ]
      }
    }
  }
}

output grafanaUrl string = 'https://${pip.properties.dnsSettings.fqdn}'
output sshCommand string = 'ssh ${adminUsername}@${pip.properties.dnsSettings.fqdn}'
output fqdn string = pip.properties.dnsSettings.fqdn
