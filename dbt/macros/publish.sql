{# Post-hook for marts: copy the model into Postgres analytics.<model> as a serving copy.
   Gold in s3://gold stays the source of truth. Disable with --vars '{publish_to_postgres: false}'. #}
{% macro publish_to_postgres() %}
    {% if var('publish_to_postgres', true) and execute %}
        create schema if not exists pg.analytics;
        create or replace table pg.analytics.{{ this.identifier }} as
            select * from {{ this }};
    {% endif %}
{% endmacro %}
