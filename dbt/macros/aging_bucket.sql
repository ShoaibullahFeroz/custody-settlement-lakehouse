{% macro aging_bucket(age_days) %}
    case when {{ age_days }} <= 3 then '1-3'
         when {{ age_days }} <= 7 then '4-7'
         when {{ age_days }} <= 30 then '8-30'
         else '30+' end
{% endmacro %}
