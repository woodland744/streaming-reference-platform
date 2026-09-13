{% set computed %}{{ dim_history('customer', 'segment') }}{% endset %}
{{ carry_forward(computed, 'customer', 'natural_key') }}
