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
