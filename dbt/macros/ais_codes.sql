{# ITU-R M.1371 navigational status code -> description (null stays null). #}
{% macro nav_status_desc(col) %}
case {{ col }}
    when 0 then 'Under way using engine'
    when 1 then 'At anchor'
    when 2 then 'Not under command'
    when 3 then 'Restricted manoeuvrability'
    when 4 then 'Constrained by draught'
    when 5 then 'Moored'
    when 6 then 'Aground'
    when 7 then 'Engaged in fishing'
    when 8 then 'Under way sailing'
    when 11 then 'Power-driven vessel towing astern'
    when 12 then 'Power-driven vessel pushing ahead / towing alongside'
    when 14 then 'AIS-SART / MOB / EPIRB active'
end
{% endmacro %}

{# AIS ship type code (1-99) -> coarse category. #}
{% macro ship_type_category(col) %}
case
    when {{ col }} is null then null
    when {{ col }} between 20 and 29 then 'Wing in ground'
    when {{ col }} = 30 then 'Fishing'
    when {{ col }} in (31, 32) then 'Towing'
    when {{ col }} in (33, 34) then 'Dredging / diving'
    when {{ col }} = 35 then 'Military'
    when {{ col }} = 36 then 'Sailing'
    when {{ col }} = 37 then 'Pleasure craft'
    when {{ col }} between 40 and 49 then 'High-speed craft'
    when {{ col }} between 50 and 59 then 'Special craft'
    when {{ col }} between 60 and 69 then 'Passenger'
    when {{ col }} between 70 and 79 then 'Cargo'
    when {{ col }} between 80 and 89 then 'Tanker'
    when {{ col }} between 90 and 99 then 'Other'
    else 'Reserved'
end
{% endmacro %}
