"""TPC-H queries for CROSS cardinality, independent operands and window scope."""

# ruff: noqa
# mypy: ignore-errors
# ruff & mypy should not try to typecheck or verify any of this

import pydough


def cross_top():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    return accounts.orders.CALCULATE(
        c, oid, running=RELSUM(total_price, by=oid.ASC(), per="acct", cumulative=True)
    )


def cross_crossed():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    rhs = accounts.orders.CALCULATE(
        c, oid, running=RELSUM(total_price, by=oid.ASC(), per="acct", cumulative=True)
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).WHERE(c == k).CALCULATE(c, oid, running)


def cross_reversed_crossed():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    lhs = accounts.orders.CALCULATE(
        c, oid, running=RELSUM(total_price, by=oid.ASC(), per="acct", cumulative=True)
    )
    rhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).WHERE(c == k).CALCULATE(c, oid, running)


def cross_top2():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    detail = accounts.orders.CALCULATE(c, oid, amount=total_price)
    return detail.CALCULATE(
        c, oid, running=RELSUM(amount, by=oid.ASC(), per="acct", cumulative=True)
    )


def cross_crossed2():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    detail = accounts.orders.CALCULATE(c, oid, amount=total_price)
    rhs = detail.CALCULATE(
        c, oid, running=RELSUM(amount, by=oid.ASC(), per="acct", cumulative=True)
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).WHERE(c == k).CALCULATE(c, oid, running)


def cross_top_neighbors():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    return accounts.orders.CALCULATE(
        c,
        oid,
        prev_oid=PREV(oid, by=oid.ASC(), per="acct"),
        next_oid=NEXT(oid, by=oid.ASC(), per="acct"),
    )


def cross_crossed_neighbors():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    rhs = accounts.orders.CALCULATE(
        c,
        oid,
        prev_oid=PREV(oid, by=oid.ASC(), per="acct"),
        next_oid=NEXT(oid, by=oid.ASC(), per="acct"),
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).WHERE(c == k).CALCULATE(c, oid, prev_oid, next_oid)


def cross_unfiltered_neighbors():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    rhs = accounts.orders.CALCULATE(
        c,
        oid,
        prev_oid=PREV(oid, by=oid.ASC(), per="acct"),
        next_oid=NEXT(oid, by=oid.ASC(), per="acct"),
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).CALCULATE(k, c, oid, prev_oid, next_oid)


def cross_post_cross_window():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    rhs = accounts.orders.CALCULATE(c, oid, amount=total_price)
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).CALCULATE(k, c, oid, cross_total=RELSUM(amount))


def cross_filtered_top():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    return accounts.orders.WHERE(total_price > 100000).CALCULATE(
        c, oid, running=RELSUM(total_price, by=oid.ASC(), per="acct", cumulative=True)
    )


def cross_filtered_crossed():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    rhs = accounts.orders.WHERE(total_price > 100000).CALCULATE(
        c, oid, running=RELSUM(total_price, by=oid.ASC(), per="acct", cumulative=True)
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).WHERE(c == k).CALCULATE(c, oid, running)


def cross_mixed_windows():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    rhs = accounts.orders.CALCULATE(
        c,
        oid,
        amount=total_price,
        running=RELSUM(total_price, by=oid.ASC(), per="acct", cumulative=True),
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).CALCULATE(k, c, oid, running, cross_total=RELSUM(amount))


def cross_top_multi():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    stage1 = accounts.orders.CALCULATE(
        c, oid, running=RELSUM(total_price, by=oid.ASC(), per="acct", cumulative=True)
    )
    return stage1.CALCULATE(
        c, oid, running, prev_oid=PREV(oid, by=oid.ASC(), per="acct")
    )


def cross_crossed_multi():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    stage1 = accounts.orders.CALCULATE(
        c, oid, running=RELSUM(total_price, by=oid.ASC(), per="acct", cumulative=True)
    )
    rhs = stage1.CALCULATE(
        c, oid, running, prev_oid=PREV(oid, by=oid.ASC(), per="acct")
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).WHERE(c == k).CALCULATE(c, oid, running, prev_oid)


def cross_nested_partition_windows():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    rhs = accounts.orders.CALCULATE(
        c,
        oid,
        amount=total_price,
        running=RELSUM(total_price, by=oid.ASC(), per="acct", cumulative=True),
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    inner = lhs.CROSS(rhs).CALCULATE(
        k, c, oid, amount, running, inner_total=RELSUM(amount)
    )
    return (
        regions.WHERE(key <= 1)
        .CALCULATE(r=key)
        .CROSS(inner)
        .CALCULATE(r, k, c, oid, running, inner_total, outer_total=RELSUM(amount))
    )


def cross_without_windows():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    rhs = accounts.orders.CALCULATE(c, oid, amount=total_price)
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).CALCULATE(k, c, oid, amount)


def cross_filtered_product_partition():
    # Partitions the filtered CROSS product by an LHS and an RHS key, so each
    # (k, c) group's running total only sees the orders that survived the
    # LHS-dependent threshold.
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key, threshold=key * 100000)
    rhs = orders.WHERE(customer_key <= 2).CALCULATE(
        c=customer_key, oid=key, amount=total_price
    )
    # Filter the product, then partition the surviving orders by both keys.
    accounts = (
        lhs.CROSS(rhs)
        .WHERE(amount > threshold)
        .CALCULATE(k, c, oid, amount)
        .PARTITION(name="acct", by=(k, c))
    )
    return accounts.orders.CALCULATE(
        k, c, oid, running=RELSUM(amount, by=oid.ASC(), per="acct", cumulative=True)
    )


def cross_rhs_window_no_per():
    rhs = orders.WHERE(customer_key <= 2).CALCULATE(
        oid=key, r=RANKING(by=key.ASC()), tot=RELSUM(total_price)
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).CALCULATE(k, oid, r, tot)


def cross_rhs_window_per_nation():
    # Customers 5 and 13 share a nation in the full TPC-H fixture.
    rhs = nations.customers.orders.WHERE(customer_key <= 14).CALCULATE(
        oid=key, s=RELSUM(total_price, per="nations")
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).CALCULATE(k, oid, s)


def cross_rhs_window_per_customer():
    rhs = customers.orders.WHERE(customer_key <= 2).CALCULATE(
        oid=key, s=RELSUM(total_price, per="customers")
    )
    lhs = nations.WHERE(key <= 1).CALCULATE(nk=key)
    return lhs.CROSS(rhs).CALCULATE(nk, oid, s)


def cross_rhs_partition_aggregate():
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    groups = accounts.CALCULATE(n=COUNT(orders))
    rhs = groups.orders.CALCULATE(
        c,
        n,
        oid,
        running=RELSUM(total_price, by=oid.ASC(), per="acct", cumulative=True),
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).WHERE(c == k).CALCULATE(c, n, oid, running)


def cross_filter_after_rhs_window():
    # The RHS window is computed on all orders, then the CROSS result is
    # filtered, so the surviving rows keep their unfiltered running totals.
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    rhs = accounts.orders.CALCULATE(
        c,
        oid,
        amount=total_price,
        running=RELSUM(total_price, by=oid.ASC(), per="acct", cumulative=True),
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).WHERE((c == k) & (amount > 100000)).CALCULATE(c, oid, running)


def cross_running_window_per_lhs_after_filter():
    # The cumulative window runs after CROSS and the match filter, scoped to
    # the LHS customer, so it only accumulates that customer's orders.
    accounts = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(c=customer_key, oid=key)
        .PARTITION(name="acct", by=c)
    )
    rhs = accounts.orders.CALCULATE(c, oid, amount=total_price)
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)

    return (
        lhs.CROSS(rhs)
        .WHERE(c == k)
        .CALCULATE(
            c,
            oid,
            running=RELSUM(amount, by=oid.ASC(), per="customers", cumulative=True),
        )
    )


def cross_total_window_per_lhs_after_filter():
    # Same as cross_running_window_per_lhs_after_filter, but with a
    # non-cumulative total per LHS customer.
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    rhs = orders.WHERE(customer_key <= 2).CALCULATE(
        c=customer_key,
        oid=key,
        amount=total_price,
    )
    return (
        lhs.CROSS(rhs)
        .WHERE(c == k)
        .CALCULATE(
            k,
            oid,
            total=RELSUM(amount, per="customers"),
        )
    )


def cross_rhs_filter_after_global_window():
    rhs = orders.WHERE(customer_key <= 2).CALCULATE(
        c=customer_key, oid=key, total=RELSUM(total_price)
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).WHERE(c == k).CALCULATE(k, oid, total)


def cross_rhs_top_k_before_window():
    rhs = (
        orders.WHERE(customer_key <= 2)
        .TOP_K(2, by=key.ASC())
        .CALCULATE(oid=key, tot=RELSUM(total_price))
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).CALCULATE(k, oid, tot)


def cross_rhs_top_k_after_window():
    rhs = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(oid=key, tot=RELSUM(total_price))
        .TOP_K(2, by=oid.ASC())
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CROSS(rhs).CALCULATE(k, oid, tot)


def cross_nested_global_windows():
    rhs = orders.WHERE(customer_key <= 2).CALCULATE(oid=key, t=RELSUM(total_price))
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    inner = lhs.CROSS(rhs).CALCULATE(k, oid, t, inner_total=RELSUM(total_price))
    return (
        regions.WHERE(key <= 1)
        .CALCULATE(rk=key)
        .CROSS(inner)
        .CALCULATE(rk, k, oid, t, inner_total, outer_total=RELSUM(total_price))
    )


def cross_lhs_has_multiple_levels():
    lhs = (
        regions.WHERE(key <= 1)
        .CALCULATE(rk=key)
        .CROSS(customers.WHERE(key <= 2).CALCULATE(k=key))
    )
    rhs = orders.WHERE(customer_key <= 2).CALCULATE(oid=key, t=RELSUM(total_price))
    return lhs.CROSS(rhs).CALCULATE(rk, k, oid, t)


def cross_window_inside_aggregate():
    ranked = orders.WHERE(customer_key <= 2).CALCULATE(oid=key, t=RELSUM(total_price))
    rhs = CROSS(regions.WHERE(key <= 1).CALCULATE(rk=key)).CROSS(ranked)
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    return lhs.CALCULATE(k, total=SUM(rhs.t))


def cross_window_in_rhs_child_subtree():
    # Explicit customer scope; the global child window is tested separately.
    ranked = orders.CALCULATE(t=RELSUM(total_price, per="customers"))
    rhs = customers.WHERE(key <= 2).CALCULATE(ck=key, total=SUM(ranked.t))
    lhs = nations.WHERE(key <= 1).CALCULATE(nk=key)
    return lhs.CROSS(rhs).CALCULATE(nk, ck, total)


def cross_explicit_per_after_join():
    rhs = orders.WHERE(customer_key <= 2).CALCULATE(
        c=customer_key, oid=key, amount=total_price
    )
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)

    accounts = lhs.CROSS(rhs).CALCULATE(k, c, oid, amount).PARTITION(name="acct", by=c)

    return accounts.orders.CALCULATE(k, c, oid, total=RELSUM(amount, per="acct"))


def cross_post_cross_window_per_lhs_ancestor():
    # The window is evaluated after CROSS so that the LHS region is an
    # accessible ancestor. Naming it from inside the RHS is a qualification
    # error, see test_qualification_errors.py.
    rhs = orders.WHERE(customer_key <= 2).CALCULATE(oid=key, amount=total_price)
    lhs = (
        regions.WHERE(key == 1)
        .CALCULATE(rk=key)
        .nations.WHERE(key <= 2)
        .CALCULATE(nk=key)
    )

    return lhs.CROSS(rhs).CALCULATE(
        rk,
        nk,
        oid,
        n=RELCOUNT(oid, per="regions"),
        total=RELSUM(amount, per="regions"),
    )


def cross_nested_per_inner_lhs():
    # The inner window is scoped to its LHS customer, before the outer CROSS.
    rhs = orders.WHERE(customer_key <= 2).CALCULATE(oid=key, amount=total_price)
    inner = (
        customers.WHERE(key <= 2)
        .CALCULATE(k=key)
        .CROSS(rhs)
        .CALCULATE(k, oid, t=RELSUM(amount, per="customers"))
    )
    lhs = regions.WHERE(key <= 1).CALCULATE(rk=key)
    return lhs.CROSS(inner).CALCULATE(rk, k, oid, t)


def cross_range_lhs():
    # A generated collection as the LHS still identifies each LHS row.
    rhs = orders.WHERE(customer_key <= 2).CALCULATE(
        oid=key, r=RANKING(by=key.ASC()), tot=RELSUM(total_price)
    )
    lhs = pydough.range_collection("rng", "i", 0, 2).CALCULATE(i)
    return lhs.CROSS(rhs).CALCULATE(i, oid, r, tot)


def cross_rhs_child_count():
    # #631: aggregate on the RHS before multiplying rows by the LHS.
    lhs = nations.WHERE(key <= 1).CALCULATE(nk=key)
    rhs = customers.WHERE(key <= 2).CALCULATE(ck=key, n=COUNT(orders))
    return lhs.CROSS(rhs).CALCULATE(nk, ck, n)


def cross_rhs_child_sum():
    # #631: each nation must retain the original total for each customer.
    lhs = nations.WHERE(key <= 1).CALCULATE(nk=key)
    rhs = customers.WHERE(key <= 2).CALCULATE(ck=key, total=SUM(orders.total_price))
    return lhs.CROSS(rhs).CALCULATE(nk, ck, total)


def cross_rhs_child_global_window():
    # #632: evaluate the child window over the global filtered orders first.
    ranked = orders.WHERE(customer_key <= 2).CALCULATE(t=RELSUM(total_price))
    rhs = customers.WHERE(key <= 2).CALCULATE(ck=key, total=SUM(ranked.t))
    lhs = nations.WHERE(key <= 1).CALCULATE(nk=key)
    return lhs.CROSS(rhs).CALCULATE(nk, ck, total)


def cross_rhs_child_top_k():
    # #632: TOP_K must choose the global first five customers, before the
    # nation join and before the outer CROSS.
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    rhs = nations.WHERE(key <= 1).CALCULATE(
        nk=key, top_total=SUM(customers.TOP_K(5, by=key.ASC()).account_balance)
    )
    return lhs.CROSS(rhs).CALCULATE(k, nk, top_total)


def cross_range_rhs_window():
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    rhs = pydough.range_collection("rng", "i", 1, 4).CALCULATE(
        i, rank=RANKING(by=i.ASC()), running=RELSUM(i, by=i.ASC(), cumulative=True)
    )
    return lhs.CROSS(rhs).CALCULATE(k, i, rank, running)


def cross_overwritten_rhs_property():
    # Keep both CALCULATE stages: collapsing them hides the overwrite regression.
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    rhs = (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(oid=key, amount=total_price)
        .CALCULATE(oid, amount=amount + 100)
    )
    return lhs.CROSS(rhs).CALCULATE(k, oid, amount)


def cross_overwritten_rhs_column():
    # The RHS replaces a real column with a calculation of the same name, so
    # CROSS must export LOWER(name), not the original column.
    lhs = regions.WHERE(key <= 1).CALCULATE(rk=key)
    rhs = nations.WHERE(key <= 2).CALCULATE(nk=key, name=LOWER(name))
    return lhs.CROSS(rhs).CALCULATE(rk, nk, name)


def cross_table_scan_child_aggregation():
    """
    Tests that aggregating a child collection after a CROSS between two
    plural table scans preserves the left-side grouping context and does
    not multiply the aggregated values.
    """
    moments = orders.WHERE(ISIN(key, (1, 2, 3))).CALCULATE(moment_id=key)
    people = customers.WHERE(key <= 2)
    return (
        moments.CROSS(people)
        .CALCULATE(
            moment_id,
            customer_id=key,
            total_ever=SUM(orders.total_price),
        )
        .ORDER_BY(moment_id.ASC(), customer_id.ASC())
    )


def cross_empty_lhs():
    lhs = customers.WHERE(key < 0).CALCULATE(k=key)
    rhs = orders.WHERE(customer_key <= 2).CALCULATE(oid=key)
    return lhs.CROSS(rhs).CALCULATE(k, oid)


def cross_empty_rhs():
    lhs = customers.WHERE(key <= 2).CALCULATE(k=key)
    rhs = orders.WHERE(customer_key < 0).CALCULATE(oid=key)
    return lhs.CROSS(rhs).CALCULATE(k, oid)
