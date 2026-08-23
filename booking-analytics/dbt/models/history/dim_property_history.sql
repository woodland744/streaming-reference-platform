{% set computed %}{{ dim_history('property', 'region') }}{% endset %}
{{ carry_forward(computed, 'property', 'natural_key') }}
