"""PyDough expressions for the shadowed partition-key regressions."""
# ruff: noqa
# mypy: ignore-errors


def shadowed_max():
    return (
        nations.CALCULATE(name=LOWER(name))
        .PARTITION(name="groups", by=name)
        .CALCULATE(name, region_key=MAX(nations.region.key))
        .ORDER_BY(name.ASC())
    )


def renamed_max():
    return (
        nations.CALCULATE(lower_name=LOWER(name))
        .PARTITION(name="groups", by=lower_name)
        .CALCULATE(lower_name, region_key=MAX(nations.region.key))
        .ORDER_BY(lower_name.ASC())
    )


def direct_max():
    return (
        nations.CALCULATE(name=LOWER(name))
        .PARTITION(name="groups", by=name)
        .CALCULATE(name, region_key=MAX(nations.region_key))
        .ORDER_BY(name.ASC())
    )


def shadowed_distinct():
    return (
        nations.CALCULATE(name=LOWER(name))
        .PARTITION(name="groups", by=name)
        .CALCULATE(name, n=NDISTINCT(nations.customers.key))
        .ORDER_BY(name.ASC())
    )


def shadowed_multiple_keys():
    return (
        nations.CALCULATE(name=LOWER(name), region_key=region_key + 10)
        .PARTITION(name="groups", by=(name, region_key))
        .CALCULATE(name, region_key, highest=MAX(nations.region.key))
        .ORDER_BY(name.ASC())
    )


def shadowed_unprojected():
    return (
        nations.CALCULATE(name=LOWER(name))
        .PARTITION(name="groups", by=name)
        .CALCULATE(highest=MAX(nations.region.key))
        .ORDER_BY(highest.ASC())
    )


def shadowed_multiple_traversals():
    return (
        nations.CALCULATE(name=LOWER(name))
        .PARTITION(name="groups", by=name)
        .CALCULATE(
            name, highest=MAX(nations.region.key), n=NDISTINCT(nations.customers.key)
        )
        .ORDER_BY(name.ASC())
    )


def shadowed_filtered():
    return (
        nations.CALCULATE(name=LOWER(name))
        .PARTITION(name="groups", by=name)
        .WHERE(COUNT(nations.customers) > 1)
        .CALCULATE(name, n=COUNT(nations.customers))
        .ORDER_BY(name.ASC())
    )


def type_changing_shadow():
    return (
        nations.CALCULATE(region_key=STRING(region_key))
        .PARTITION(name="groups", by=region_key)
        .CALCULATE(region_key, highest=MAX(nations.region.key))
        .ORDER_BY(region_key.ASC())
    )


def defog_shadowed_count():
    return (
        treatments.CALCULATE(
            treatment_id=JOIN_STRINGS("-", doctor.first_name, doctor.last_name)
        )
        .PARTITION(name="g", by=treatment_id)
        .CALCULATE(
            treatment_id, n=COUNT(treatments), d=NDISTINCT(treatments.doctor.doc_id)
        )
        .ORDER_BY(treatment_id.ASC())
    )


def defog_renamed_count():
    return (
        treatments.CALCULATE(
            doctor_label=JOIN_STRINGS("-", doctor.first_name, doctor.last_name)
        )
        .PARTITION(name="g", by=doctor_label)
        .CALCULATE(
            doctor_label, n=COUNT(treatments), d=NDISTINCT(treatments.doctor.doc_id)
        )
        .ORDER_BY(doctor_label.ASC())
    )


def nested_partition_aggregation():
    return (
        orders.PARTITION(name="dates", by=order_date)
        .CALCULATE(order_year=YEAR(order_date))
        .PARTITION(name="years", by=order_year)
        .CALCULATE(n_orders_in_year=COUNT(dates.orders))
        .dates.CALCULATE(
            order_date, pct_of_year=100.0 * COUNT(orders) / n_orders_in_year
        )
        .TOP_K(3, by=(pct_of_year.DESC(), order_date.ASC()))
    )
