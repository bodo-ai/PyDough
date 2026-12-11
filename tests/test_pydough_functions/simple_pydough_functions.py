"""
Various functions containing PyDough code snippets for testing purposes.
"""
# ruff: noqa
# mypy: ignore-errors
# ruff & mypy should not try to typecheck or verify any of this

import pandas as pd
import datetime


def simple_scan():
    return orders.CALCULATE(key)


def simple_filter():
    return orders.CALCULATE(o_orderkey=key, o_totalprice=total_price).WHERE(
        o_totalprice < 1000.0
    )


def simple_scan_top_five():
    return orders.CALCULATE(key).TOP_K(5, by=key.ASC())


def simple_filter_top_five():
    return (
        orders.CALCULATE(key, total_price)
        .WHERE(total_price < 1000.0)
        .TOP_K(5, by=key.DESC())
    )


def order_info_per_priority():
    # Find information about the highest total price order for each priority
    # type in 1992. Specifically, for each order priority, the key & total
    # price of the order. Order the results by priority.
    prios = orders.WHERE(YEAR(order_date) == 1992).PARTITION(
        name="priorities", by=order_priority
    )
    return (
        prios.orders.WHERE(RANKING(by=total_price.DESC(), per="priorities") == 1)
        .CALCULATE(order_priority, order_key=key, order_total_price=total_price)
        .ORDER_BY(order_priority.ASC())
    )


def dumb_aggregation():
    return nations.TOP_K(2, by=name.ASC()).CALCULATE(
        nation_name=name,
        a1=MIN(region.name),
        a2=MAX(region.name),
        a3=SUM(region.key),
        a4=COUNT(KEEP_IF(region.key, region.name != "AMERICA")),
        a5=COUNT(region),
        a6=AVG(region.key),
        a7=ANYTHING(region.name),
        a8=MEDIAN(region.key),
    )


def good_explode_01():
    return nations.EXPLODE(
        name,
        "exploded_nation",
        value_name="v",
        index_name="i",
        version="array",
        filtering=True,
        is_distinct=False,
    )


def good_explode_02():
    return nations.EXPLODE(
        name,
        "exploded_nation",
        value_name="v",
        index_name="i",
        version="array",
        filtering=True,
        is_distinct=True,
    )


def good_explode_03():
    return nations.EXPLODE(
        name,
        "exploded_nation",
        value_name="v",
        index_name="i",
        version="array",
        filtering=False,
        is_distinct=False,
    )


def good_explode_04():
    return nations.EXPLODE(
        name,
        "exploded_nation",
        value_name="v",
        index_name="i",
        version="array",
        filtering=False,
        is_distinct=True,
    )


def good_explode_05():
    return nations.EXPLODE(
        name,
        "exploded_nation",
        value_name="v",
        index_name="i",
        version="string",
        delimiter=" ",
        filtering=True,
        is_distinct=False,
    )


def good_explode_06():
    return nations.EXPLODE(
        name,
        "exploded_nation",
        value_name="v",
        index_name="i",
        version="string",
        delimiter=" ",
        filtering=True,
        is_distinct=True,
    )


def good_explode_07():
    return nations.EXPLODE(
        name,
        "exploded_nation",
        value_name="v",
        index_name="i",
        version="string",
        delimiter=" ",
        filtering=False,
        is_distinct=False,
    )


def good_explode_08():
    return nations.EXPLODE(
        name,
        "exploded_nation",
        value_name="v",
        index_name="i",
        version="string",
        delimiter=" ",
        filtering=False,
        is_distinct=True,
    )


def good_explode_09():
    return (
        nations.CALCULATE(region_name=region.name)
        .EXPLODE(
            name,
            "exploded_nation",
            value_name="v",
            index_name="i",
            version="string",
            delimiter=" ",
            filtering=True,
            is_distinct=False,
        )
        .WHERE(v[:1] != region_name[:1])
        .customers
    )


def simple_collation():
    return (
        suppliers.CALCULATE(
            p=PERCENTILE(
                by=(
                    COUNT(supply_records).ASC(),
                    name,
                    address,
                    nation_key,
                    phone,
                    account_balance.DESC(),
                    comment,
                )
            ),
            r=RANKING(
                by=(
                    key,
                    COUNT(supply_records),
                    name.DESC(),
                    address,
                    nation_key,
                    phone,
                    account_balance.ASC(),
                    comment,
                )
            ),
        )
        .ORDER_BY(
            COUNT(supply_records).ASC(),
            name,
            address,
            nation_key,
            phone,
            account_balance.DESC(),
            comment,
        )
        .TOP_K(
            5,
            by=(
                key,
                COUNT(supply_records),
                name.DESC(),
                address,
                nation_key,
                phone,
                account_balance.ASC(),
                comment,
            ),
        )
    )


def absurd_window_per():
    return (
        regions.nations.customers.orders.lines.supplier.nation.suppliers.nation.customers.nation.region.CALCULATE(
            w1=RELSIZE(per="regions"),
            w2=RELSIZE(per="nations:1"),
        )
        .CALCULATE(
            w3=RELSIZE(per="customers:2"),
            w4=RELSIZE(per="orders:1"),
        )
        .CALCULATE(
            w5=RELSIZE(per="lines"),
            w6=RELSIZE(per="supplier:1"),
        )
        .CALCULATE(
            w7=RELSIZE(per="nation:3"),
            w8=RELSIZE(per="suppliers:1"),
        )
        .CALCULATE(
            w9=RELSIZE(per="nation:2"),
            w10=RELSIZE(per="customers:1"),
        )
        .CALCULATE(
            w11=RELSIZE(per="nation:1"),
            w12=RELSIZE(),
        )
    )


def absurd_partition_window_per():
    return (
        lines.PARTITION(
            name="groups", by=(ship_mode, ship_date, status, return_flag, part_key)
        )
        .PARTITION(name="groups", by=(ship_mode, ship_date, status, return_flag))
        .PARTITION(name="groups", by=(ship_mode, ship_date, status))
        .PARTITION(name="groups", by=(ship_mode, ship_date))
        .PARTITION(name="groups", by=(ship_mode))
        .groups.groups.groups.groups.lines.order.CALCULATE(
            w1=RELSIZE(per="groups:1"),
            w2=RELSIZE(per="groups:2"),
            w3=RELSIZE(per="groups:3"),
            w4=RELSIZE(per="groups:4"),
            w5=RELSIZE(per="groups:5"),
        )
    )


def year_month_nation_orders():
    # Finds the 5 largest instances of numbers of orders made in a month of a
    # year by customers in a nation, only looking at nations from Asia and
    # Africa.
    selected_regions = regions.WHERE(ISIN(name, ("ASIA", "AFRICA")))
    urgent_orders = (
        selected_regions.nations.CALCULATE(nation_name=name)
        .customers.orders.WHERE(order_priority == "1-URGENT")
        .CALCULATE(
            nation_name,
            order_year=YEAR(order_date),
            order_month=MONTH(order_date),
        )
    )
    groups = urgent_orders.PARTITION(
        name="groups", by=(nation_name, order_year, order_month)
    )
    return groups.CALCULATE(
        nation_name, order_year, order_month, n_orders=COUNT(orders)
    ).TOP_K(5, by=n_orders.DESC())


def parts_quantity_increase_95_96():
    # Find the 3 parts with the largest increase in quantity ordered by
    # rail from 1995 to 1996, breaking ties alphabetically by name.
    # Only consider parts with a small size and that have at least one
    # qualifying order from both years.
    orders_95 = lines.WHERE((YEAR(order.order_date) == 1995) & (ship_mode == "RAIL"))
    orders_96 = lines.WHERE((YEAR(order.order_date) == 1996) & (ship_mode == "RAIL"))
    return (
        parts.WHERE(STARTSWITH(container, "SM") & HAS(orders_95) & HAS(orders_96))
        .CALCULATE(name, qty_95=SUM(orders_95.quantity), qty_96=SUM(orders_96.quantity))
        .TOP_K(3, by=((qty_96 - qty_95).DESC(), name.ASC()))
    )


def rank_a():
    return customers.CALCULATE(rank=RANKING(by=account_balance.DESC()))


def rank_b():
    return orders.CALCULATE(rank=RANKING(by=(order_priority.ASC()), allow_ties=True))


def rank_c():
    return orders.CALCULATE(
        order_date, rank=RANKING(by=order_date.ASC(), allow_ties=True, dense=True)
    )


def floor_and_ceil():
    return TPCH.CALCULATE(
        floor_frac=FLOOR(5.6),
        ceil_frac=CEIL(5.4),
        floor_frac_neg=FLOOR(-5.4),
        ceil_frac_neg=CEIL(-5.6),
        floor_int=FLOOR(6),
        ceil_int=CEIL(6),
        floor_int_neg=FLOOR(-6),
        ceil_int_neg=CEIL(-6),
    )


def floor_and_ceil_2():
    return supply_records.CALCULATE(
        supplier_key=supplier_key,
        part_key=part_key,
        complete_parts=FLOOR(available_quantity),
        total_cost=CEIL(supply_cost * FLOOR(available_quantity)),
    ).TOP_K(10, by=total_cost.DESC())


def rank_nations_by_region():
    return nations.CALCULATE(name, rank=RANKING(by=region.name.ASC(), allow_ties=True))


def rank_nations_per_region_by_customers():
    return regions.nations.CALCULATE(
        nation_name=name,
        rank=RANKING(by=(COUNT(customers).DESC(), name), per="regions"),
    ).TOP_K(5, by=rank.ASC())


def rank_parts_per_supplier_region_by_size():
    return (
        regions.CALCULATE(region_name=name)
        .nations.suppliers.supply_records.part.CALCULATE(
            key,
            region=region_name,
            rank=RANKING(
                by=(size.DESC(), container.DESC(), part_type.DESC()),
                per="regions",
                allow_ties=True,
                dense=True,
            ),
        )
        .TOP_K(15, by=(key.ASC(), region.ASC()))
    )


def rank_with_filters_a():
    return customers.CALCULATE(
        n=name, r=RANKING(by=(account_balance.DESC(), name.ASC()))
    ).WHERE((ENDSWITH(n, "0")) & (r <= 30))


def rank_with_filters_b():
    return customers.CALCULATE(
        n=name, r=RANKING(by=(account_balance.DESC(), name.ASC()))
    ).WHERE((ENDSWITH(name, "0")) & (r <= 30))


def rank_with_filters_c():
    return (
        parts.PARTITION(name="sizes", by=size)
        .TOP_K(5, by=size.DESC())
        .parts.CALCULATE(size, name)
        .WHERE(RANKING(by=(retail_price.DESC(), key.ASC()), per="sizes") == 1)
    )


def first_order_per_customer():
    # For each customer, find the total price of the first order they made and
    # when it was made. Pick the 5 customers with the highest such values.
    # If a customer ordered multiple orders on the first such day, pick the one
    # with the lowest key. Only consider customers with at least $9k in their
    # account. Only look at customers with at least one order.
    first_order = orders.WHERE(
        RANKING(by=(order_date.ASC(), key.ASC()), per="customers") == 1
    ).SINGULAR()
    return (
        customers.WHERE(account_balance >= 9000.0)
        .WHERE(HAS(first_order))
        .CALCULATE(
            name,
            first_order_date=first_order.order_date,
            first_order_price=first_order.total_price,
        )
        .TOP_K(5, by=first_order_price.DESC())
    )


def percentile_nations():
    # For every nation, give its name & its bucket from 1-5 ordered by name
    # alphabetically
    return nations.CALCULATE(name, p=PERCENTILE(by=name.ASC(), n_buckets=5))


def percentile_customers_per_region():
    # For each region, give the name of all customers in that region that are
    # in the 95th percentile in terms of account balance (larger percentile
    # means more money) and whose phone number ends in two zeros, sorted by the
    # name of the customers
    return (
        regions.nations.customers.CALCULATE(name)
        .WHERE(
            (PERCENTILE(by=(account_balance.ASC()), per="regions") == 95)
            & ENDSWITH(phone, "00")
        )
        .ORDER_BY(name.ASC())
    )


def regional_suppliers_percentile():
    # For each region, find the suppliers in the top 0.1% by number of parts
    # they supply, breaking ties by name, only keeping the suppliers in the top
    pct = PERCENTILE(
        by=(COUNT(supply_records).ASC(), name.ASC()), per="regions", n_buckets=1000
    )
    return regions.nations.suppliers.CALCULATE(name).WHERE(
        HAS(supply_records) & (pct == 1000)
    )


def prev_next_regions():
    # Sorts the regions alphabetically and finds the previous and next regions'
    # names in a rolling window.
    return regions.CALCULATE(
        two_preceding=PREV(name, n=2, by=name.ASC()),
        one_preceding=PREV(name, by=name.ASC()),
        current_region=name,
        one_following=NEXT(name, by=name.ASC()),
        two_following=PREV(name, n=-2, by=name.ASC()),
    ).ORDER_BY(current_region.ASC())


def avg_order_diff_per_customer():
    # Finds the 5 customers with the highest average difference in days between
    # orders made. Only consider Japanese customers and urgent orders.
    prev_order_date_by_cust = PREV(order_date, by=order_date.ASC(), per="customers")
    order_info = orders.WHERE(order_priority == "1-URGENT").CALCULATE(
        day_diff=DATEDIFF("days", prev_order_date_by_cust, order_date)
    )
    selected_customers = customers.WHERE(nation.name == "JAPAN").WHERE(HAS(order_info))
    return selected_customers.CALCULATE(name, avg_diff=AVG(order_info.day_diff)).TOP_K(
        5, by=avg_diff.DESC()
    )


def yoy_change_in_num_orders():
    # For every year, counts the number of orders made in that year and the
    # percentage change from the previous year.
    years = orders.CALCULATE(year=YEAR(order_date)).PARTITION(name="years", by=year)
    current_year_orders = COUNT(orders)
    prev_year_orders = PREV(COUNT(orders), by=year.ASC())
    return years.CALCULATE(
        year,
        current_year_orders=current_year_orders,
        pct_change=100.0
        * FLOAT(current_year_orders - prev_year_orders)
        / prev_year_orders,
    ).ORDER_BY(year.ASC())


def first_order_in_year():
    # Find all orders that do not have a previous order in the same year
    # (breaking ties by order key).
    previous_order_date = PREV(order_date, by=(order_date.ASC(), key.ASC()))
    return (
        orders.WHERE(MONTH(order_date) == 1)
        .WHERE(
            ABSENT(previous_order_date)
            | (YEAR(previous_order_date) != YEAR(order_date))
        )
        .CALCULATE(order_date, key)
        .ORDER_BY(order_date.ASC())
    )


def customer_largest_order_deltas():
    # For each customer, find the highest positive/negative difference in
    # revenue between one of their orders and and the most recent order before
    # it, ignoring their first ever order. Return the 5 customers with the
    # largest such difference. Only consider customers with orders. Only
    # consider customers in the AUTOMOBILE market segment, orders made in
    # 1994, and lineitems shipepd by air also in 1994.
    line_revenue = extended_price * (1 - discount)
    order_revenue = SUM(
        lines.WHERE((ship_mode == "AIR") & (YEAR(ship_date) == 1994))
        .CALCULATE(r=line_revenue)
        .r
    )
    previous_order_revenue = PREV(order_revenue, by=order_date.ASC(), per="customers")
    orders_info = (
        orders.WHERE(YEAR(order_date) == 1994)
        .WHERE(PRESENT(previous_order_revenue))
        .CALCULATE(revenue_delta=order_revenue - previous_order_revenue)
    )
    return (
        customers.WHERE(market_segment == "AUTOMOBILE")
        .CALCULATE(
            max_diff=MAX(orders_info.revenue_delta),
            min_diff=MIN(orders_info.revenue_delta),
        )
        .WHERE(HAS(orders_info))
        .CALCULATE(
            name,
            largest_diff=IFF(ABS(min_diff) > max_diff, min_diff, max_diff),
        )
        .TOP_K(5, by=largest_diff.DESC())
    )


def suppliers_bal_diffs():
    # Finds the 5 suppliers with the largest difference in account balance from
    # the supplier with the next smallest account balance in the same region.
    return (
        regions.CALCULATE(region_name=name)
        .nations.suppliers.CALCULATE(
            name,
            region_name,
            acctbal_delta=account_balance
            - PREV(account_balance, by=account_balance.ASC(), per="regions"),
        )
        .TOP_K(5, by=acctbal_delta.DESC())
    )


def month_year_sliding_windows():
    # Finds all months where the total amount spent by customers on urgent
    # orders in that month was more than the preceding/following month,
    # and the amount spent in that year was more than the following year.
    ym_groups = (
        orders.WHERE(order_priority == "1-URGENT")
        .CALCULATE(year=YEAR(order_date), month=MONTH(order_date))
        .PARTITION(
            name="months",
            by=(year, month),
        )
        .CALCULATE(month_total_spent=SUM(orders.total_price))
    )
    y_groups = (
        ym_groups.PARTITION(name="years", by=year)
        .CALCULATE(
            curr_year_total_spent=SUM(months.month_total_spent),
            next_year_total_spent=NEXT(
                SUM(months.month_total_spent), by=year.ASC(), default=0.0
            ),
        )
        .WHERE(curr_year_total_spent > next_year_total_spent)
    )
    return (
        y_groups.months.WHERE(
            (
                month_total_spent
                > PREV(month_total_spent, by=(year.ASC(), month.ASC()), default=0.0)
            )
            & (
                month_total_spent
                > NEXT(month_total_spent, by=(year.ASC(), month.ASC()), default=0.0)
            )
        )
        .CALCULATE(year, month)
        .ORDER_BY(year.ASC(), month.ASC())
    )


def avg_gap_prev_urgent_same_clerk():
    # Finds the average gap in days between each urgent order and the previous
    # urgent order handled by the same clerk
    urgent_orders = orders.WHERE(order_priority == "1-URGENT")
    clerk_groups = urgent_orders.PARTITION(name="clerks", by=clerk)
    order_info = clerk_groups.orders.CALCULATE(
        delta=DATEDIFF(
            "days", PREV(order_date, by=order_date.ASC(), per="clerks"), order_date
        )
    )
    return TPCH.CALCULATE(avg_delta=AVG(order_info.delta))


def customer_most_recent_orders():
    # Finds the 3 customers with the highest total value from their 5 most
    # recent urgent orders, breaking ties in favor of the lower order key.
    most_recent_orders = orders.BEST(
        per="customers", by=(order_date.DESC(), key.ASC()), n_best=5
    )
    return (
        customers.WHERE(HAS(most_recent_orders))
        .CALCULATE(name, total_recent_value=SUM(most_recent_orders.total_price))
        .TOP_K(3, by=total_recent_value.DESC())
    )


def richest_customer_per_region():
    # Identifies the name of the customer with the largest account balance in
    # every region, breaking ties by the customer's name alphabetically, and
    # including the name of the customer's nation.
    return (
        regions.CALCULATE(region_name=name)
        .nations.CALCULATE(nation_name=name)
        .customers.BEST(
            per="regions",
            by=(account_balance.DESC(), name.ASC()),
        )
        .CALCULATE(
            region_name, nation_name, customer_name=name, balance=account_balance
        )
    )


def n_orders_first_day():
    # Counts how many orders were made on the first recorded day of orders.
    first_day_orders = orders.BEST(by=order_date.ASC(), allow_ties=True)
    return TPCH.CALCULATE(n_orders=COUNT(first_day_orders))


def wealthiest_supplier():
    # Identifies the richest supplier globally, breaking ties alphabetically.
    return suppliers.BEST(by=(account_balance.DESC(), name.ASC())).CALCULATE(
        name, account_balance
    )


def supplier_best_part():
    # For each French supplier, identifies the part that the supplier shipped
    # the largest quantity of in 1994, ignoring shipments that were taxed. List
    # out the supplier name, part name, quantity and number of such shipments
    # for the 3 suppliers with the highest such quantities, breaking ties alphabetically.
    selected_suppliers = suppliers.WHERE(nation.name == "FRANCE")
    selected_lines = lines.WHERE((YEAR(ship_date) == 1994) & (tax == 0))
    best_part_supplied = (
        supply_records.WHERE(HAS(selected_lines))
        .CALCULATE(
            part_name=part.name,
            quantity=SUM(selected_lines.quantity),
            n_shipments=COUNT(selected_lines),
        )
        .BEST(
            per="suppliers",
            by=quantity.DESC(),
        )
    )
    return (
        selected_suppliers.WHERE(HAS(best_part_supplied))
        .CALCULATE(
            supplier_name=name,
            part_name=best_part_supplied.part_name,
            total_quantity=best_part_supplied.quantity,
            n_shipments=best_part_supplied.n_shipments,
        )
        .TOP_K(3, by=(total_quantity.DESC(), supplier_name.ASC()))
    )


def nation_window_aggs():
    # Calculating multiple global windowed aggregations for each nation, only
    # considering nations whose names do not start with a vowel.
    return (
        nations.WHERE(~ISIN(name[:1], ("A", "E", "I", "O", "U")))
        .CALCULATE(
            nation_name=name,
            key_sum=RELSUM(key),
            key_avg=RELAVG(key),
            n_short_comment=RELCOUNT(KEEP_IF(comment, LENGTH(comment) < 75)),
            n_nations=RELSIZE(),
        )
        .ORDER_BY(region_key.ASC(), nation_name.ASC())
    )


def region_orders_from_nations_richest():
    # Find the orders from the wealthiest customer in each nation, breaking
    # ties alphabetically by customer name.
    nations_richest_customers = nations.customers.BEST(
        per="nations", by=(account_balance.DESC(), name.ASC())
    ).orders
    return regions.CALCULATE(
        region_name=name, n_orders=COUNT(nations_richest_customers)
    ).ORDER_BY(region_name.ASC())


def regional_first_order_best_line_part():
    # For each region, identify the first order made by a customer in that region,
    # (breaking ties by order key), and the name of the part from that order
    # with the largest quantity shipped, breaking ties by line number within
    # the order.
    first_order = nations.customers.orders.WHERE(YEAR(order_date) == 1992).BEST(
        per="regions", by=(order_date.ASC(), key.ASC())
    )
    largest_quantity_line = first_order.lines.WHERE(YEAR(ship_date) == 1992).BEST(
        per="regions", by=(quantity.DESC(), line_number.ASC())
    )
    return regions.CALCULATE(
        region_name=name, part_name=largest_quantity_line.part.name
    ).ORDER_BY(region_name.ASC())


def orders_versus_first_orders():
    # Identify the 5 biggest day gaps between an order and the customer's first
    # order. Include the customer name, the day gap, and the key or the order.
    # Break ties alphabetically by customer name. Only consider customers from
    # Vietnam.
    first_order_from_cust = (
        customer.WHERE(nation.name == "VIETNAM")
        .CALCULATE(customer_name=name)
        .orders.BEST(per="customer", by=(order_date.ASC(), key.ASC()))
    )
    return orders.CALCULATE(
        customer_name=first_order_from_cust.customer_name,
        order_key=key,
        days_since_first_order=DATEDIFF(
            "days", first_order_from_cust.order_date, order_date
        ),
    ).TOP_K(5, by=(days_since_first_order.DESC(), customer_name.ASC()))


def region_nation_window_aggs():
    # Calculating multiple windowed aggregations for each nation, per-region,
    # only considering nations whose names do not start with a vowel.
    return (
        regions.nations.WHERE(~ISIN(name[:1], ("A", "E", "I", "O", "U")))
        .CALCULATE(
            nation_name=name,
            key_sum=RELSUM(key, per="regions"),
            key_avg=RELAVG(key, per="regions"),
            n_short_comment=RELCOUNT(
                KEEP_IF(comment, LENGTH(comment) < 75), per="regions"
            ),
            n_nations=RELSIZE(per="regions"),
        )
        .ORDER_BY(region_key.ASC(), nation_name.ASC())
    )


def cumulative_stock_analysis():
    # Analyzes successfull ticker transactions in April 2023 with the following
    # cumulative analyses for each transaction:
    # - What ordinal transaction was it within the day
    # - What percentage of all transactions made so far were for Apple/Amazon
    # - What is the total number of net stocks bought (subtracting sold)
    # - What is the rolling average of the amount of money spent on all of the
    #   transactions so far.
    # - What is the number of buy transactions made within the day so far.
    return (
        transactions.WHERE(
            (YEAR(date_time) == 2023) & (MONTH(date_time) == 4) & (status == "success")
        )
        .CALCULATE(txn_day=DATETIME(date_time, "start of day"))
        .PARTITION(name="days", by=txn_day)
        .transactions.CALCULATE(
            date_time,
            txn_within_day=RELSIZE(by=date_time.ASC(), cumulative=True, per="days"),
            n_buys_within_day=RELCOUNT(
                KEEP_IF(transaction_type, transaction_type == "buy"),
                by=date_time.ASC(),
                cumulative=True,
                per="days",
            ),
            pct_apple_txns=ROUND(
                (
                    100.0
                    * RELSUM(
                        ISIN(ticker.symbol, ("AAPL", "AMZN")),
                        by=date_time.ASC(),
                        cumulative=True,
                    )
                )
                / RELSIZE(by=date_time.ASC(), cumulative=True),
                2,
            ),
            share_change=RELSUM(
                IFF(transaction_type == "buy", shares, -shares),
                by=date_time.ASC(),
                cumulative=True,
            ),
            rolling_avg_amount=ROUND(
                RELAVG(amount, by=date_time.ASC(), cumulative=True), 2
            ),
        )
        .ORDER_BY(date_time.ASC())
    )


def time_threshold_reached():
    # For every day in 2023, find the time of the first transaction made that
    # represents at least 50% of all shares bought/sold that day so far
    # having been completed.
    return (
        transactions.WHERE((YEAR(date_time) == 2023))
        .CALCULATE(txn_day=DATETIME(date_time, "start of day"))
        .PARTITION(name="days", by=txn_day)
        .transactions.CALCULATE(
            pct_of_day=(
                100.0 * RELSUM(shares, by=date_time.ASC(), cumulative=True, per="days")
            )
            / RELSUM(shares, per="days"),
        )
        .WHERE(pct_of_day >= 50.0)
        .BEST(by=pct_of_day.ASC(), per="days")
        .CALCULATE(date_time)
        .ORDER_BY(date_time)
    )


def window_sliding_frame_relsize():
    return customers.transactions_made.CALCULATE(
        transaction_id,
        w1=RELSIZE(by=(date_time.ASC(), transaction_id.ASC()), frame=(-4, 0)),
        w2=RELSIZE(
            by=(date_time.ASC(), transaction_id.ASC()), frame=(-4, 0), per="customers"
        ),
        w3=RELSIZE(by=(date_time.ASC(), transaction_id.ASC()), frame=(0, None)),
        w4=RELSIZE(
            by=(date_time.ASC(), transaction_id.ASC()), frame=(0, None), per="customers"
        ),
        w5=RELSIZE(by=(date_time.ASC(), transaction_id.ASC()), frame=(None, -1)),
        w6=RELSIZE(
            by=(date_time.ASC(), transaction_id.ASC()),
            frame=(None, -1),
            per="customers",
        ),
        w7=RELSIZE(by=(date_time.ASC(), transaction_id.ASC()), frame=(-3, 5)),
        w8=RELSIZE(
            by=(date_time.ASC(), transaction_id.ASC()), frame=(-3, 5), per="customers"
        ),
    ).TOP_K(8, by=date_time.ASC())


def window_sliding_frame_relsum():
    return customers.transactions_made.CALCULATE(
        transaction_id,
        w1=RELSUM(shares, by=(date_time.ASC(), transaction_id.ASC()), frame=(0, 4)),
        w2=RELSUM(
            shares,
            by=(date_time.ASC(), transaction_id.ASC()),
            frame=(0, 4),
            per="customers",
        ),
        w3=RELSUM(shares, by=(date_time.ASC(), transaction_id.ASC()), frame=(0, None)),
        w4=RELSUM(
            shares,
            by=(date_time.ASC(), transaction_id.ASC()),
            frame=(0, None),
            per="customers",
        ),
        w5=RELSUM(shares, by=(date_time.ASC(), transaction_id.ASC()), frame=(None, 1)),
        w6=RELSUM(
            shares,
            by=(date_time.ASC(), transaction_id.ASC()),
            frame=(None, 1),
            per="customers",
        ),
        w7=RELSUM(shares, by=(date_time.ASC(), transaction_id.ASC()), frame=(-5, -1)),
        w8=RELSUM(
            shares,
            by=(date_time.ASC(), transaction_id.ASC()),
            frame=(-5, -1),
            per="customers",
        ),
    ).TOP_K(8, by=date_time.ASC())


def supplier_pct_national_qty():
    # Find the 5 African suppliers with the highest percentage of total
    # quantity of product shipped from them out of all suppliers in that nation
    # meeting certain criteria. Include for each such supplier their name,
    # nation name, the quantity, and the percentage. The criteria are that the
    # shipments were done in 1998, they were shipped by ship, the part shipped
    # had "tomato" in the name and was a large container. Also, when
    # finding the sum for each naiton and the best suppliers, ignore all
    # suppliers with a negative account balance and whose comments do not
    # contain the word "careful".
    selected_lines = lines.WHERE(
        (YEAR(ship_date) == 1995)
        & (ship_mode == "SHIP")
        & CONTAINS(part.name, "tomato")
        & STARTSWITH(part.container, "LG")
        & (QUARTER(ship_date) < 3)
    )
    supp_qty = SUM(selected_lines.quantity)
    return (
        nations.WHERE(region.name == "AFRICA")
        .CALCULATE(nation_name=name)
        .suppliers.WHERE((account_balance >= 8000.0) & CONTAINS(comment, "careful"))
        .CALCULATE(
            supplier_name=name,
            nation_name=nation_name,
            supplier_quantity=supp_qty,
            national_qty_pct=100.0
            * supp_qty
            / KEEP_IF(
                RELSUM(supp_qty, per="nations"), RELSUM(supp_qty, per="nations") > 0
            ),
        )
        .TOP_K(5, by=national_qty_pct.DESC())
    )


def window_filter_order_1():
    # Counts how many german customers made at least 1 order in 1992, but
    # fewer orders in 1992 than the average for all german customers (including
    # those who did not make any orders in 1992).
    selected_orders = orders.WHERE(YEAR(order_date) == 1992)
    selected_customers = customers.WHERE(nation.name == "GERMANY").WHERE(
        (COUNT(selected_orders) < RELAVG(COUNT(selected_orders))) & HAS(selected_orders)
    )
    return TPCH.CALCULATE(n=COUNT(selected_customers))


def window_filter_order_2():
    # Same as window_filter_order_1 but written differnetly.
    selected_orders = orders.WHERE(YEAR(order_date) == 1992)
    selected_customers = customers.WHERE(nation.name == "GERMANY").WHERE(
        HAS(selected_orders) & (COUNT(selected_orders) < RELAVG(COUNT(selected_orders)))
    )
    return TPCH.CALCULATE(n=COUNT(selected_customers))


def window_filter_order_3():
    # Same as window_filter_order_1 but written differnetly.
    selected_orders = orders.WHERE(YEAR(order_date) == 1992)
    selected_customers = (
        customers.WHERE(nation.name == "GERMANY")
        .WHERE(COUNT(selected_orders) < RELAVG(COUNT(selected_orders)))
        .WHERE(HAS(selected_orders))
    )
    return TPCH.CALCULATE(n=COUNT(selected_customers))


def window_filter_order_4():
    # Same as window_filter_order_1 but compares the number of orders
    # against the average number of orders made only by german customers with
    # at least one order made in 1992.
    selected_orders = orders.WHERE(YEAR(order_date) == 1992)
    selected_customers = (
        customers.WHERE(nation.name == "GERMANY")
        .WHERE(HAS(selected_orders))
        .WHERE(COUNT(selected_orders) < RELAVG(COUNT(selected_orders)))
    )
    return TPCH.CALCULATE(n=COUNT(selected_customers))


def window_filter_order_5():
    # Count how many orders were made in 1995 by a customer in the building
    # market segment where the account balance of the customer is below the
    # account balance of all customers (treating those not in the building
    # market segment as having an account balance of 0)
    selected_customer = customer.WHERE(market_segment == "BUILDING")
    selected_orders = orders.WHERE(YEAR(order_date) == 1995).WHERE(
        (
            selected_customer.account_balance
            < RELAVG(DEFAULT_TO(selected_customer.account_balance, 0))
        )
        & HAS(selected_customer)
    )
    return TPCH.CALCULATE(n=COUNT(selected_orders))


def window_filter_order_6():
    # Same as window_filter_order_5 but written differnetly.
    selected_customer = customer.WHERE(market_segment == "BUILDING")
    selected_orders = (
        orders.WHERE(YEAR(order_date) == 1995)
        .WHERE(
            selected_customer.account_balance
            < RELAVG(DEFAULT_TO(selected_customer.account_balance, 0))
        )
        .WHERE(HAS(selected_customer))
    )
    return TPCH.CALCULATE(n=COUNT(selected_orders))


def window_filter_order_7():
    # Same as window_filter_order_5 but only compares against the average
    # account balance of customers in the building market segment.
    selected_customer = customer.WHERE(market_segment == "BUILDING")
    selected_orders = (
        orders.WHERE(YEAR(order_date) == 1995)
        .WHERE(HAS(selected_customer))
        .WHERE(
            selected_customer.account_balance
            < RELAVG(selected_customer.account_balance)
        )
    )
    return TPCH.CALCULATE(n=COUNT(selected_orders))


def window_filter_order_8():
    # Counts how many French customers have no orders made in January of 1995
    # and have and account balance less than the total number of orders made by
    # French customers in January of 1998.
    selected_orders = orders.WHERE(
        (YEAR(order_date) == 1998) & (MONTH(order_date) == 1)
    )
    selected_customers = customers.WHERE((nation.name == "FRANCE")).WHERE(
        (account_balance < (RELSUM(COUNT(selected_orders)))) & HASNOT(selected_orders)
    )
    return TPCH.CALCULATE(n=COUNT(selected_customers))


def window_filter_order_9():
    # Counts how many orders made through clerk #1 have a customer not in the
    # building market segment, and also a total price below 5% of the average
    # total of all order total prices from per such customers.
    selected_custoemrs = customer.WHERE(market_segment == "BUILDING").CALCULATE(
        total_spent=SUM(orders.total_price)
    )
    selected_orders = orders.WHERE(clerk == "Clerk#000000001").WHERE(
        (total_price < (0.05 * RELAVG(selected_custoemrs.total_spent)))
        & HASNOT(selected_custoemrs)
    )
    return TPCH.CALCULATE(n=COUNT(selected_orders))


def window_filter_order_10():
    # Same as window_filter_order_9 but filters to only consider orders without
    # any such customers before computig the average (a paradox that will
    # always be False)
    selected_custoemrs = customer.WHERE(market_segment == "BUILDING").CALCULATE(
        total_spent=SUM(orders.total_price)
    )
    selected_orders = (
        orders.WHERE(clerk == "Clerk#000000001")
        .WHERE(HASNOT(selected_custoemrs))
        .WHERE((total_price < (0.05 * RELAVG(selected_custoemrs.total_spent))))
    )
    return TPCH.CALCULATE(n=COUNT(selected_orders))


"""
-- 525
SELECT COUNT(*)
FROM (
    select o_totalprice, marker, AVG(total_spent) OVER () as global_avg
    from orders
    left join (
        select c_custkey, SUM(o_totalprice) as total_spent, 1 as marker
        from customer
        inner join orders on c_custkey = o_custkey
        where c_mktsegment = 'BUILDING'
        group by c_custkey
    )
    on c_custkey = o_custkey
    WHERE o_clerk = 'Clerk#000000001'
)
WHERE marker IS NULL AND o_totalprice < 0.05 * global_avg
;

-- 525
SELECT COUNT(*)
FROM (
    select o_totalprice, marker, AVG(total_spent) OVER () as global_avg
    from orders
    inner join (
        select c_custkey, SUM(o_totalprice) as total_spent, 1 as marker
        from customer
        inner join orders on c_custkey = o_custkey
        where c_mktsegment = 'BUILDING'
        group by c_custkey
    )
    on c_custkey = o_custkey
    WHERE o_clerk = 'Clerk#000000001'
)
WHERE marker IS NULL AND o_totalprice < 0.05 * global_avg
;
"""


def highest_priority_per_year():
    # For each year, identify the priority with the highest percentage of
    # made in that year with that priority, listing the year, priority, and
    # percentage. Sort the results by year.
    order_info = orders.CALCULATE(order_year=YEAR(order_date))
    yp_groups = order_info.PARTITION(
        name="years_priorities", by=(order_priority, order_year)
    ).CALCULATE(n_orders=COUNT(orders))
    year_groups = yp_groups.PARTITION(name="years", by=order_year)
    return (
        year_groups.years_priorities.CALCULATE(
            order_year,
            highest_priority=order_priority,
            priority_pct=100.0 * n_orders / RELSUM(n_orders, per="years"),
        )
        .WHERE(RANKING(by=priority_pct.DESC(), per="years") == 1)
        .ORDER_BY(order_year.ASC())
    )


def nation_best_order():
    # For each Asian nation, identify the most expensive order made by a
    # customer in that nation in 1998, listing the nation name, customer
    # name, order key, the order's price, and percentage of the price of
    # all orders made in 1998. Order the nations alphabetically.
    selected_nations = nations.WHERE(region.name == "ASIA")
    best_order = (
        customers.CALCULATE(customer_name=name)
        .orders.WHERE(YEAR(order_date) == 1998)
        .CALCULATE(
            order_value=total_price,
            value_percentage=100.0 * total_price / RELSUM(total_price, per="nations"),
            order_key=key,
        )
        .BEST(by=order_value.DESC(), per="nations")
    )
    return (
        selected_nations.WHERE(HAS(best_order))
        .CALCULATE(
            nation_name=name,
            customer_name=best_order.customer_name,
            order_key=best_order.order_key,
            order_value=best_order.order_value,
            value_percentage=best_order.value_percentage,
        )
        .ORDER_BY(name.ASC())
    )


def nation_acctbal_breakdown():
    # For each American nation, identify the number of customers with negative
    # versus non-negative account balances, the median account balance for each
    # as well as the median account balance of all customers in the nation.
    customer_info = customers.CALCULATE(
        negative_acctbal=KEEP_IF(account_balance, account_balance < 0),
        non_negative_acctbal=KEEP_IF(account_balance, account_balance >= 0),
    )
    return (
        nations.WHERE(region.name == "AMERICA")
        .CALCULATE(
            nation_name=name,
            n_red_acctbal=COUNT(customer_info.negative_acctbal),
            n_black_acctbal=COUNT(customer_info.non_negative_acctbal),
            median_red_acctbal=MEDIAN(customer_info.negative_acctbal),
            median_black_acctbal=MEDIAN(customer_info.non_negative_acctbal),
            median_overall_acctbal=MEDIAN(customer_info.account_balance),
        )
        .ORDER_BY(nation_name.ASC())
    )


def region_acctbal_breakdown():
    # For each region identify the number of customers with negative versus
    # non-negative account balances, the median account balance for each
    # as well as the median account balance of all customers in the nation.
    customer_info = nations.customers.CALCULATE(
        negative_acctbal=KEEP_IF(account_balance, account_balance < 0),
        non_negative_acctbal=KEEP_IF(account_balance, account_balance >= 0),
    )
    return (
        regions.CALCULATE(region_name=name)
        .CALCULATE(
            region_name,
            n_red_acctbal=COUNT(customer_info.negative_acctbal),
            n_black_acctbal=COUNT(customer_info.non_negative_acctbal),
            median_red_acctbal=MEDIAN(customer_info.negative_acctbal),
            median_black_acctbal=MEDIAN(customer_info.non_negative_acctbal),
            median_overall_acctbal=MEDIAN(customer_info.account_balance),
        )
        .ORDER_BY(region_name.ASC())
    )


def global_acctbal_breakdown():
    # Count the number of customers with negative versus non-negative account
    # balances, the median account balance for each as well as the median
    # account balance of all customers in the nation.
    customer_info = customers.CALCULATE(
        negative_acctbal=KEEP_IF(account_balance, account_balance < 0),
        non_negative_acctbal=KEEP_IF(account_balance, account_balance >= 0),
    )
    return TPCH.CALCULATE(
        n_red_acctbal=COUNT(customer_info.negative_acctbal),
        n_black_acctbal=COUNT(customer_info.non_negative_acctbal),
        median_red_acctbal=MEDIAN(customer_info.negative_acctbal),
        median_black_acctbal=MEDIAN(customer_info.non_negative_acctbal),
        median_overall_acctbal=MEDIAN(customer_info.account_balance),
    )


def top_customers_by_orders():
    # Finds the keys of the 5 customers with the most orders.
    return customers.CALCULATE(
        customer_key=key,
        n_orders=COUNT(orders),
    ).TOP_K(5, by=(COUNT(orders).DESC(), customer_key.ASC()))


def bad_child_reuse_1():
    # Compute the top 10 customers by account balance, list their keys and
    # number of orders, only keep ones that have orders.
    return (
        customers.CALCULATE(cust_key=key, n_orders=COUNT(orders))
        .TOP_K(10, by=(account_balance.DESC(), n_orders.ASC()))
        .WHERE(HAS(orders))
        .ORDER_BY(cust_key.ASC())
    )


def bad_child_reuse_2():
    # Compute the top 10 customers by account balance, (after filtering to only
    # include the customers that have orders). For each, calculate the number
    # orders the customers made and the total number of customers in the same
    # nation.
    return (
        nations.customers.CALCULATE(cust_key=key, n_orders=COUNT(orders))
        .CALCULATE(cust_key, n_orders, n_cust=RELSIZE(per="nations"))
        .WHERE(HAS(orders))
        .TOP_K(10, by=account_balance.DESC())
    )


def bad_child_reuse_3():
    # Same as bad_child_reuse_2, written slightly differently.
    return (
        nations.customers.CALCULATE(
            cust_key=key, n_orders=COUNT(orders), n_cust=RELSIZE(per="nations")
        )
        .WHERE(HAS(orders))
        .TOP_K(10, by=account_balance.DESC())
        .CALCULATE(cust_key, n_orders, n_cust)
    )


def bad_child_reuse_4():
    # For each customer whose number of orders is below the average for
    # all orders made by customers in the same nation, find the top 10
    # customers by account balance (only considering customers with orders),
    # and calculate the number of orders they made.
    return (
        nations.customers.WHERE(COUNT(orders) < RELAVG(COUNT(orders), per="nations"))
        .WHERE(HAS(orders))
        .TOP_K(10, by=account_balance.DESC())
        .CALCULATE(cust_key=key, n_orders=COUNT(orders))
    )


def bad_child_reuse_5():
    # Compute the top 10 customers by account balance, list their keys and
    # number of orders, only keep ones that have no orders.
    return (
        customers.CALCULATE(cust_key=key, n_orders=COUNT(orders))
        .TOP_K(10, by=(account_balance.DESC(), key.DESC()))
        .WHERE(HASNOT(orders))
    )


def aggregation_analytics_1():
    # What 8 large products produced by Supplier#000009450 generated the LEAST
    # revenue for them in between 1995 and 1996? Include any products the
    # supplier produces that generated NO revenue for the supplier during that
    # time period, and break ties alphabetically by part name. Use the ship
    # adte to determine which orders are in the time period.
    selected_lines = lines.WHERE(ISIN(YEAR(ship_date), (1995, 1996))).CALCULATE(
        revenue=extended_price * (1 - discount) * (1 - tax) - quantity * ps_supply_cost
    )
    return (
        supply_records.WHERE(
            (supplier.name == "Supplier#000009450") & STARTSWITH(part.container, "LG")
        )
        .CALCULATE(ps_supply_cost=supply_cost)
        .CALCULATE(
            part_name=part.name,
            revenue_generated=ROUND(SUM(selected_lines.revenue), 2),
        )
        .TOP_K(8, by=(revenue_generated.ASC(), part_name.ASC()))
    )


def aggregation_analytics_2():
    # What 4 small products produced by Supplier#000000182 generated the LEAST
    # revenue for them in between 1995 and 1996? Do NOT include any products
    # the supplier produces that generated NO revenue for the supplier during
    # that time period, and break ties alphabetically by part name. Use the ship
    # adte to determine which orders are in the time period.
    selected_lines = lines.WHERE(ISIN(YEAR(ship_date), (1995, 1996))).CALCULATE(
        revenue=extended_price * (1 - discount) * (1 - tax) - quantity * ps_supply_cost
    )
    return (
        supply_records.WHERE(
            (supplier.name == "Supplier#000000182") & STARTSWITH(part.container, "SM")
        )
        .CALCULATE(ps_supply_cost=supply_cost)
        .WHERE(HAS(selected_lines))
        .CALCULATE(
            part_name=part.name,
            revenue_generated=ROUND(SUM(selected_lines.revenue), 2),
        )
        .TOP_K(4, by=(revenue_generated.ASC(), part_name.ASC()))
    )


def aggregation_analytics_3():
    # What 3 medium products produced by Supplier#000002103 generated the LEAST
    # revenue per quantity ordered in 1994? Do NOT include any products the
    # supplier produces that generated NO revenue for the supplier during that
    # time period, and break ties alphabetically by part name. Use the ship
    # adte to determine which orders are in the time period.
    selected_lines = lines.WHERE(YEAR(ship_date) == 1994).CALCULATE(
        revenue=extended_price * (1 - discount) * (1 - tax) - quantity * ps_supply_cost
    )
    return (
        supply_records.WHERE(
            (supplier.name == "Supplier#000000182") & STARTSWITH(part.container, "MED")
        )
        .CALCULATE(ps_supply_cost=supply_cost)
        .WHERE(HAS(selected_lines))
        .CALCULATE(
            part_name=part.name,
            revenue_ratio=ROUND(
                SUM(selected_lines.revenue) / SUM(selected_lines.quantity), 2
            ),
        )
        .TOP_K(3, by=(revenue_ratio.ASC(), part_name.ASC()))
    )


def function_sampler():
    # Functions tested:
    # JOIN_STRINGS,
    # ROUND (with and without precision),
    # KEEP_IF,
    # PRESENT,
    # ABSENT,
    # MONOTONIC
    return (
        regions.CALCULATE(region_name=name)
        .nations.CALCULATE(nation_name=name)
        .customers.CALCULATE(
            a=JOIN_STRINGS("-", region_name, nation_name, name[16:]),
            b=ROUND(account_balance, 1),
            c=KEEP_IF(name, phone[:1] == "3"),
            d=PRESENT(KEEP_IF(name, phone[1:2] == "1")),
            e=ABSENT(KEEP_IF(name, phone[14:] == "7")),
            f=ROUND(account_balance),
        )
        .WHERE(MONOTONIC(0.0, account_balance, 100.0))
        .TOP_K(10, by=address.ASC())
    )


def datetime_current():
    return TPCH.CALCULATE(
        d1=DATETIME("now", "start of year", "5 months", "-1 DAY"),
        d2=DATETIME("current_date", "start  of mm", "+24 hours"),
        d3=DATETIME(
            " Current Timestamp ", "start of day", "+12 hours", "-150 minutes", "+2 s"
        ),
    )


def datetime_relative():
    selected_orders = orders.TOP_K(
        10, by=(customer_key.ASC(), order_date.ASC())
    ).ORDER_BY(order_date.ASC())
    return selected_orders.CALCULATE(
        d1=DATETIME(order_date, "Start of Year"),
        d2=DATETIME(order_date, "START OF MONTHS"),
        d3=DATETIME(
            order_date,
            "-11 years",
            "+9 months",
            " - 7 DaYs ",
            "+5 h",
            "-3 minutes",
            "+1 second",
        ),
        d4=DATETIME(pd.Timestamp("2025-07-04 12:58:45"), "start of hour"),
        d5=DATETIME(pd.Timestamp("2025-07-04 12:58:45"), "start of minute"),
        d6=DATETIME(pd.Timestamp("2025-07-14 12:58:45"), "+ 1000000 seconds"),
    )


def datetime_sampler():
    # Near-exhaustive edge cases coverage testing for DATETIME strings. The
    # terms were generated via random combination selection of various ways
    # of augmenting the base/modifier terms.
    return orders.CALCULATE(
        DATETIME("2025-07-04 12:58:45"),
        DATETIME("2024-12-31 11:59:00"),
        DATETIME("2025-01-01"),
        DATETIME("1999-03-14"),
        DATETIME("now"),
        DATETIME(" Now "),
        DATETIME("NOW\n\t\t\r"),
        DATETIME("current_date"),
        DATETIME(" Current_Date "),
        DATETIME("CURRENT_DATE\n\t\t\r"),
        DATETIME("cUrReNt_Timestamp"),
        DATETIME(" Current_Timestamp "),
        DATETIME("CURRENT_TIMESTAMP\n\t\t\r"),
        DATETIME("current date"),
        DATETIME(" Current Date "),
        DATETIME("CURRENT DATE\n\t\t\r"),
        DATETIME("current timestamp"),
        DATETIME(" Current Timestamp "),
        DATETIME("CURRENT TIMESTAMP\n\t\t\r"),
        DATETIME(order_date),
        DATETIME("CURRENT_DATE\n\t\t\r", "start of seconds"),
        DATETIME("current date", "\n  Start  Of\tY\n\n", "+8 minutes", "-141 mm"),
        DATETIME(
            "CURRENT_TIMESTAMP\n\t\t\r",
            "\tSTART\tOF\tmonth\t",
            "\tSTART\tOF\tsecond\t",
            "\tSTART\tOF\thour\t",
        ),
        DATETIME(
            " Current Timestamp ",
            "start of h",
            "START of    SECOND",
            "START of    HOUR",
        ),
        DATETIME("NOW\n\t\t\r", "- 96 H", "15 year"),
        DATETIME(
            "CURRENT_TIMESTAMP\n\t\t\r",
            "\n  Start  Of\tY\n\n",
            "-3 years",
            "\n  Start  Of\tM\n\n",
            "+65 month",
        ),
        DATETIME(order_date, "-56 h", "start of year"),
        DATETIME(
            "CURRENT_TIMESTAMP\n\t\t\r",
            "-63 days",
            "START of    MINUTE",
            "start of seconds",
        ),
        DATETIME("CURRENT_DATE\n\t\t\r", "\n  Start  Of\tMonth\n\n"),
        DATETIME("NOW\n\t\t\r", "-312 hour", "start of s", " \n +\t48 \nYear \n\r "),
        DATETIME(
            "CURRENT TIMESTAMP\n\t\t\r",
            " 75 DAY",
            "\n  Start  Of\tDays\n\n",
            "+600 minutes",
            " \n -\t294 \nDays \n\r ",
        ),
        DATETIME(
            " Current Date ",
            "\n  Start  Of\tMonths\n\n",
            " \n +\t480 \nMm \n\r ",
            " \n -\t45 \nY \n\r ",
        ),
        DATETIME(
            " CuRrEnT dAtE ",
            "- 270 MINUTES",
            "- 34 SECONDS",
            "\tSTART\tOF\td\t",
            "start of second",
        ),
        DATETIME("current timestamp", "START of    MM", " \n \t213 \nS \n\r "),
        DATETIME(
            " Now ", "\n  Start  Of\tMonth\n\n", "13 minute", "28 year", "+344 second"
        ),
        DATETIME("CURRENT_DATE\n\t\t\r", "\tSTART\tOF\tdays\t"),
        DATETIME("2025-01-01", "START of    H", "+ 49 MINUTE", "+91 y"),
        DATETIME("CURRENT_DATE\n\t\t\r", "START of    YEARS", "\tSTART\tOF\td\t"),
        DATETIME("NOW\n\t\t\r", "start of days", "START of    YEARS"),
        DATETIME("2025-07-04 12:58:45", "\tSTART\tOF\tmonths\t", " \n \t22 \nM \n\r "),
        DATETIME("current_date", "START of    YEAR"),
        DATETIME(
            order_date,
            "+ 82 S",
            "415 second",
            " \n -\t160 \nSecond \n\r ",
            "START of    Y",
        ),
        DATETIME(" Current Date ", "192 months"),
        DATETIME(
            "CURRENT TIMESTAMP\n\t\t\r",
            "START of    H",
            "start of minute",
            "\n  Start  Of\tHours\n\n",
            "+ 486 M",
        ),
        DATETIME(
            "CURRENT_TIMESTAMP\n\t\t\r", "\n  Start  Of\tSeconds\n\n", "- 50 HOURS"
        ),
        DATETIME(
            "CURRENT_TIMESTAMP\n\t\t\r",
            " 297 D",
            "72 months",
            " \n -\t92 \nMonth \n\r ",
            "\tSTART\tOF\thours\t",
        ),
        DATETIME("now", " \n +\t285 \nSeconds \n\r ", "\tSTART\tOF\tday\t"),
        DATETIME("1999-03-14", "+62 d"),
        DATETIME(
            "current_date",
            "START of    MM",
            "+1 hour",
            "start of mm",
            " \n -\t21 \nDay \n\r ",
        ),
        DATETIME("current timestamp", "+212 minute", " \n +\t368 \nYears \n\r "),
        DATETIME(
            "2024-12-31 11:59:00",
            "\n  Start  Of\tMonths\n\n",
            "\n  Start  Of\tYears\n\n",
            "\n  Start  Of\tMinutes\n\n",
            "start of m",
        ),
        DATETIME("1999-03-14", "START of    HOURS", "start of day"),
        DATETIME(
            "now",
            " \n -\t60 \nH \n\r ",
            "START of    D",
            "START of    MINUTE",
            "+196 years",
        ),
        DATETIME(
            "current timestamp",
            "-40 hours",
            " \n -\t385 \nDay \n\r ",
            "start of m",
            " \n +\t29 \nHour \n\r ",
        ),
        DATETIME(
            " Current Date ", "+405 days", "start of hour", "\tSTART\tOF\tminutes\t"
        ),
        DATETIME(
            " Current Timestamp ",
            "\tSTART\tOF\tyear\t",
            "\n  Start  Of\tS\n\n",
            " \n +\t98 \nY \n\r ",
            " \n \t96 \nMonth \n\r ",
        ),
        DATETIME(
            " Now ",
            "\tSTART\tOF\tminutes\t",
            "\tSTART\tOF\ts\t",
            "start of day",
            "78 seconds",
        ),
        DATETIME(
            " Current Date ",
            " 136 HOURS",
            " \n +\t104 \nM \n\r ",
            "-104 months",
            " \n \t312 \nD \n\r ",
        ),
        DATETIME(" Current_Date ", "+ 45 MM", "-135 s"),
        YEAR("Current Date"),
        YEAR(pd.Timestamp("2025-07-04 12:58:45")),
        YEAR("1999-03-14"),
        MONTH("Current Date"),
        MONTH(datetime.date(2001, 6, 30)),
        MONTH("1999-03-14"),
        DAY("Current Date"),
        DAY(pd.Timestamp("2025-07-04 12:58:45")),
        DAY("2025-07-04 12:58:45"),
        HOUR("CURRENT_TIMESTAMP"),
        HOUR(datetime.date(2001, 6, 30)),
        HOUR("2024-01-01"),
        MINUTE("CURRENT_TIMESTAMP"),
        MINUTE(pd.Timestamp("2024-12-25 20:30:59")),
        MINUTE("2024-01-01"),
        SECOND("now"),
        SECOND(pd.Timestamp("2025-07-04 12:58:45")),
        SECOND("1999-03-14"),
        DATEDIFF("year", "2018-02-14 12:41:06", "NOW"),
        DATEDIFF("years", order_date, datetime.date(2022, 11, 24)),
        DATEDIFF("month", datetime.date(2005, 6, 30), "1999-03-14"),
        DATEDIFF(
            "months", datetime.datetime(2006, 5, 1, 12, 0), datetime.date(2022, 11, 24)
        ),
        DATEDIFF("day", "CurrentTimestamp", "CURRENTDATE"),
        DATEDIFF("days", "1999-03-14", "CURRENTDATE"),
        DATEDIFF("hour", "NOW", "CURRENTDATE"),
        DATEDIFF("hours", datetime.date(2005, 6, 30), order_date),
        DATEDIFF("minute", "NOW", datetime.datetime(2006, 5, 1, 12, 0)),
        DATEDIFF("minutes", order_date, pd.Timestamp("2021-01-01 07:35:00")),
        DATEDIFF(
            "second", datetime.date(2022, 11, 24), pd.Timestamp("2021-01-01 07:35:00")
        ),
        DATEDIFF("seconds", datetime.date(2005, 6, 30), "2018-02-14 12:41:06"),
        DATEDIFF("year", order_date, datetime.datetime(2006, 5, 1, 12, 0)),
        DATEDIFF("years", "2018-02-14 12:41:06", order_date),
        DATEDIFF("month", order_date, datetime.datetime(2019, 7, 4, 11, 30)),
        DATEDIFF(
            "months", datetime.datetime(2019, 7, 4, 11, 30), "2018-02-14 12:41:06"
        ),
        DATEDIFF("day", "CURRENTDATE", order_date),
        DATEDIFF("days", datetime.datetime(2019, 7, 4, 11, 30), "CURRENTDATE"),
        DATEDIFF("hour", datetime.date(2022, 11, 24), "1999-03-14"),
        DATEDIFF("hours", "2018-02-14 12:41:06", pd.Timestamp("2020-12-31 00:31:06")),
        DATEDIFF(
            "minute", datetime.date(2005, 6, 30), pd.Timestamp("2020-12-31 00:31:06")
        ),
        DATEDIFF("minutes", "CurrentTimestamp", "2018-02-14 12:41:06"),
        DATEDIFF("second", "CURRENTDATE", "1999-03-14"),
        DATEDIFF(
            "seconds",
            datetime.date(2022, 11, 24),
            datetime.datetime(2019, 7, 4, 11, 30),
        ),
    )


def loop_generated_terms():
    # Using a loop & dictionary to generate PyDough calculate terms
    terms = {"name": name}
    for i in range(3):
        terms[f"interval_{i}"] = COUNT(
            customers.WHERE(MONOTONIC(i * 1000, account_balance, (i + 1) * 1000))
        )
    return nations.CALCULATE(**terms)


def function_defined_terms():
    # Using a regular function to generate PyDough calculate terms
    def interval_n(n):
        return COUNT(
            customers.WHERE(MONOTONIC(n * 1000, account_balance, (n + 1) * 1000))
        )

    return nations.CALCULATE(
        name,
        interval_7=interval_n(7),
        interval_4=interval_n(4),
        interval_13=interval_n(13),
    )


def function_defined_terms_with_duplicate_names():
    # Using a regular function to generate PyDough calculate terms with the
    # function argument same as collection's fields.
    def interval_n(n, name="test"):
        return COUNT(
            customers.WHERE(MONOTONIC(n * 1000, account_balance, (n + 1) * 1000))
        )

    return nations.CALCULATE(
        name,
        redefined_name=name,
        interval_7=interval_n(7),
        interval_4=interval_n(4),
        interval_13=interval_n(13),
    )


def lambda_defined_terms():
    # Using a lambda function to generate PyDough calculate terms
    interval_n = lambda n: COUNT(
        customers.WHERE(MONOTONIC(n * 1000, account_balance, (n + 1) * 1000))
    )

    return nations.CALCULATE(
        name,
        interval_7=interval_n(7),
        interval_4=interval_n(4),
        interval_13=interval_n(13),
    )


def dict_comp_terms():
    # Using a dictionary comprehension to generate PyDough calculate terms
    terms = {"name": name}
    terms.update(
        {
            f"interval_{i}": COUNT(
                customers.WHERE(MONOTONIC(i * 1000, account_balance, (i + 1) * 1000))
            )
            for i in range(3)
        }
    )
    return nations.CALCULATE(**terms)


def list_comp_terms():
    # Using a list comprehension to generate PyDough calculate terms
    terms = [name]
    terms.extend(
        [
            COUNT(customers.WHERE(MONOTONIC(i * 1000, account_balance, (i + 1) * 1000)))
            for i in range(3)
        ]
    )
    return nations.CALCULATE(*terms)


def set_comp_terms():
    # Using a set comprehension to generate PyDough calculate terms
    terms = [name]
    terms.extend(
        set(
            {
                COUNT(
                    customers.WHERE(
                        MONOTONIC(i * 1000, account_balance, (i + 1) * 1000)
                    )
                )
                for i in range(3)
            }
        )
    )
    sorted_terms = sorted(terms, key=lambda x: repr(x))
    return nations.CALCULATE(*sorted_terms)


def generator_comp_terms():
    # Using a generator comprehension to generate PyDough calculate terms
    terms = {"name": name}
    for term, value in (
        (
            f"interval_{i}",
            COUNT(
                customers.WHERE(MONOTONIC(i * 1000, account_balance, (i + 1) * 1000))
            ),
        )
        for i in range(3)
    ):
        terms[term] = value
    return nations.CALCULATE(**terms)


def partition_as_child():
    # Count how many part sizes have an above-average number of parts of that
    # size.
    size_groups = parts.PARTITION(name="sizes", by=size).CALCULATE(n_parts=COUNT(parts))
    return TPCH.CALCULATE(avg_n_parts=AVG(size_groups.n_parts)).CALCULATE(
        n_parts=COUNT(size_groups.WHERE(n_parts > avg_n_parts))
    )


def agg_partition():
    # Doing a global aggregation on the output of a partition aggregation
    yearly_data = (
        orders.CALCULATE(year=YEAR(order_date))
        .PARTITION(name="years", by=year)
        .CALCULATE(n_orders=COUNT(orders))
    )
    return TPCH.CALCULATE(best_year=MAX(yearly_data.n_orders))


def multi_partition_access_1():
    # A use of multiple PARTITION and stepping into partition children that is
    # a no-op.
    data = tickers.CALCULATE(symbol).TOP_K(5, by=symbol.ASC())
    grps_a = data.PARTITION(name="cet", by=(currency, exchange, ticker_type))
    grps_b = grps_a.PARTITION(name="ce", by=(currency, exchange))
    grps_c = grps_b.PARTITION(name="e", by=exchange)
    return grps_c.ce.cet.tickers


def multi_partition_access_2():
    # Identify transactions that are below the average number of shares for
    # transactions of the same combinations of (customer, stock, type), or
    # the same combination of (customer, stock), or the same customer.
    cust_tick_typ_groups = transactions.PARTITION(
        name="ctt_groups",
        by=(customer_id, ticker_id, transaction_type),
    ).CALCULATE(cus_tick_typ_avg_shares=AVG(transactions.shares))
    cust_tick_groups = cust_tick_typ_groups.PARTITION(
        name="ct_groups", by=(customer_id, ticker_id)
    ).CALCULATE(cust_tick_avg_shares=AVG(ctt_groups.transactions.shares))
    cus_groups = cust_tick_groups.PARTITION(name="c_groups", by=customer_id).CALCULATE(
        cust_avg_shares=AVG(ct_groups.ctt_groups.transactions.shares)
    )
    return (
        cus_groups.ct_groups.ctt_groups.transactions.WHERE(
            (shares < cus_tick_typ_avg_shares)
            & (shares < cust_tick_avg_shares)
            & (shares < cust_avg_shares)
        )
        .CALCULATE(
            transaction_id,
            customer.name,
            ticker.symbol,
            transaction_type,
            cus_tick_typ_avg_shares,
            cust_tick_avg_shares,
            cust_avg_shares,
        )
        .ORDER_BY(transaction_id.ASC())
    )


def multi_partition_access_3():
    # Find all daily price updates whose closing price was the high mark for
    # that ticker, but not for tickers of that type.
    data = tickers.CALCULATE(symbol, ticker_type).daily_prices
    ticker_groups = data.PARTITION(name="tickers", by=ticker_id).CALCULATE(
        ticker_high_price=MAX(daily_prices.close)
    )
    type_groups = ticker_groups.daily_prices.PARTITION(
        name="types", by=ticker_type
    ).CALCULATE(type_high_price=MAX(daily_prices.close))
    return (
        type_groups.daily_prices.WHERE(
            (close == ticker_high_price) & (close < type_high_price)
        )
        .CALCULATE(symbol, close)
        .ORDER_BY(symbol.ASC())
    )


def multi_partition_access_4():
    # Find all transactions that were the largest for a customer of that ticker
    # (by number of shares) but not the largest for that customer overall.
    cust_ticker_groups = transactions.PARTITION(
        name="groups", by=(customer_id, ticker_id)
    ).CALCULATE(cust_ticker_max_shares=MAX(transactions.shares))
    cust_groups = cust_ticker_groups.PARTITION(
        name="cust_groups", by=customer_id
    ).CALCULATE(cust_max_shares=MAX(groups.cust_ticker_max_shares))
    return (
        cust_groups.groups.transactions.WHERE(
            (shares >= cust_ticker_max_shares) & (shares < cust_max_shares)
        )
        .CALCULATE(transaction_id)
        .ORDER_BY(transaction_id.ASC())
    )


def multi_partition_access_5():
    # Find all transactions where more than 80% of all transactions of that
    # that ticker were of that type, but less than 20% of all transactions of
    # that type were from that ticker. List the transaction ID, the number of
    # transactions of that ticker/type, ticker, and type. Sort by the number of
    # transactions of that ticker/type, breaking ties by transaction ID.
    ticker_type_groups = transactions.PARTITION(
        name="groups", by=(ticker_id, transaction_type)
    ).CALCULATE(n_ticker_type_trans=COUNT(transactions))
    ticker_groups = ticker_type_groups.PARTITION(
        name="tickers", by=ticker_id
    ).CALCULATE(n_ticker_trans=SUM(groups.n_ticker_type_trans))
    type_groups = ticker_groups.groups.PARTITION(
        name="types", by=transaction_type
    ).CALCULATE(n_type_trans=SUM(groups.n_ticker_type_trans))
    return (
        type_groups.groups.transactions.CALCULATE(
            transaction_id,
            n_ticker_type_trans,
            n_ticker_trans,
            n_type_trans,
        )
        .WHERE(
            ((n_ticker_type_trans / n_ticker_trans) > 0.8)
            & ((n_ticker_type_trans / n_type_trans) < 0.2)
        )
        .ORDER_BY(n_ticker_type_trans.ASC(), transaction_id.ASC())
    )


def multi_partition_access_6():
    # Find all transactions that are the only transaction of that type for
    # that ticker, or the only transaction of that type for that customer,
    # but not the only transaction for that customer, type, or ticker. List
    # the transaction IDs in ascending order.
    ticker_type_groups = transactions.PARTITION(
        name="groups", by=(ticker_id, transaction_type)
    ).CALCULATE(n_ticker_type_trans=COUNT(transactions))
    ticker_groups = ticker_type_groups.PARTITION(name="groups", by=ticker_id).CALCULATE(
        n_ticker_trans=SUM(groups.n_ticker_type_trans)
    )
    type_groups = ticker_groups.groups.PARTITION(
        name="groups", by=transaction_type
    ).CALCULATE(n_type_trans=SUM(groups.n_ticker_type_trans))
    cust_type_groups = type_groups.groups.transactions.PARTITION(
        name="groups",
        by=(customer_id, transaction_type),
    ).CALCULATE(n_cust_type_trans=COUNT(transactions))
    cust_groups = cust_type_groups.PARTITION(name="groups", by=customer_id).CALCULATE(
        n_cust_trans=SUM(groups.n_cust_type_trans)
    )
    return (
        cust_groups.groups.transactions.CALCULATE(transaction_id)
        .WHERE(
            ((n_ticker_type_trans == 1) | (n_cust_type_trans == 1))
            & (n_cust_trans > 1)
            & (n_type_trans > 1)
            & (n_ticker_trans > 1)
        )
        .ORDER_BY(transaction_id.ASC())
    )


def double_partition():
    # Doing a partition aggregation on the output of a partition aggregation
    year_month_data = (
        orders.CALCULATE(year=YEAR(order_date), month=MONTH(order_date))
        .PARTITION(
            name="months",
            by=(year, month),
        )
        .CALCULATE(n_orders=COUNT(orders))
    )
    return year_month_data.PARTITION(
        name="years",
        by=year,
    ).CALCULATE(year, best_month=MAX(months.n_orders))


def triple_partition():
    # Doing three layers of partitioned aggregation. Goal of the question:
    # for each region, calculate the average percentage of purchases made from
    # suppliers in that region belonging to the most common part type shipped
    # from the supplier region to the customer region, averaging across all
    # customer region. Only considers lineitems from June of 1992 where the
    # container is small.
    line_info = (
        parts.CALCULATE(part_type)
        .WHERE(STARTSWITH(container, "SM"))
        .lines.WHERE((MONTH(ship_date) == 6) & (YEAR(ship_date) == 1992))
        .CALCULATE(supp_region=supplier.nation.region.name)
        .order.WHERE(YEAR(order_date) == 1992)
        .CALCULATE(cust_region=customer.nation.region.name)
    )
    rrt_combos = line_info.PARTITION(
        name="combos", by=(supp_region, cust_region, part_type)
    ).CALCULATE(n_instances=COUNT(order))
    rr_combos = rrt_combos.PARTITION(
        name="region_pairs", by=(supp_region, cust_region)
    ).CALCULATE(percentage=100.0 * MAX(combos.n_instances) / SUM(combos.n_instances))
    return (
        rr_combos.PARTITION(
            name="supplier_regions",
            by=supp_region,
        )
        .CALCULATE(supp_region, avg_percentage=AVG(region_pairs.percentage))
        .ORDER_BY(supp_region.ASC())
    )


def hour_minute_day():
    """
    Return the transaction IDs with the hour, minute, and second extracted from
    transaction timestamps for specific ticker symbols ("AAPL","GOOGL","NFLX"),
    ordered by transaction ID in ascending order. Only considered transactions
    from 2023.
    """
    return (
        transactions.CALCULATE(
            transaction_id, HOUR(date_time), MINUTE(date_time), SECOND(date_time)
        )
        .WHERE(
            ISIN(ticker.symbol, ("AAPL", "GOOGL", "NFLX")) & (YEAR(date_time) == 2023)
        )
        .ORDER_BY(transaction_id.ASC())
    )


def exponentiation():
    return daily_prices.CALCULATE(
        low_square=low**2,
        low_sqrt=SQRT(low),
        low_cbrt=POWER(low, 1 / 3),
    ).TOP_K(10, by=low_square.ASC())


def args_kwargs():
    def impl(*args, **kwargs):
        terms = {}
        for i, color in enumerate(args):
            terms[f"n_{color}"] = COUNT(parts.WHERE(CONTAINS(part_name, color)))
        for n, size in kwargs.items():
            terms[n] = COUNT(parts.WHERE(size == size))
        return TPCH.CALCULATE(**terms)

    result = impl("tomato", "almond", small=10, large=40)
    return result


def unpacking():
    start, end = (1992, 1994)
    selects_orders = orders.WHERE(MONOTONIC(start, YEAR(order_date), end))
    return selects_orders


def nested_unpacking():
    a, (b, c) = ["GERMANY", ["FRANCE", "ARGENTINA"]]
    chosen_customers = customers.WHERE(ISIN(nation.name, (a, b, c)))
    return chosen_customers


def unpacking_in_iterable():
    terms = {}
    for i, j in zip(range(5), range(1992, 1997)):
        terms[f"c{i}"] = COUNT(orders.WHERE(YEAR(order_date) == j))
    return nations.CALCULATE(**terms)


def with_import_statement():
    import tempfile as tf
    import logging.config

    logging.config.dictConfig({"version": 1})
    from os import path as opath

    result1 = opath.join("folder", "file.txt")
    with tf.TemporaryFile() as tf_handle1, tf.TemporaryFile() as tf_handle2:
        tf_handle1.write(b"Canada")
        tf_handle2.write(b"Mexico")
        tf_handle1.seek(0)
        tf_handle2.seek(0)
        a = str(tf_handle1.read().decode("utf-8"))
        b = str(tf_handle2.read().decode("utf-8"))
        return customers.WHERE(ISIN(nation.name, (a, b)))


def exception_handling():
    try:
        raise Exception("Canada")
    except Exception as e:
        country = str(e)
        return customers.WHERE(ISIN(nation.name, (country, "Mexico")))
    finally:
        pass


def class_handling():
    class Customer:
        def __init__(self, countries):
            self._countries = countries

        def query(self):
            return customers.WHERE(ISIN(nation.name, self._countries))

    return Customer(("Canada", "Mexico")).query()


def annotated_assignment():
    direction1: str
    direction1 = "SOUTH "
    specific_region: tuple[str, str] = "WEST", "AMERICA"
    chosen_region: str = direction1 + " ".join(specific_region)
    return nations.WHERE(region.name == chosen_region)


def abs_round_magic_method():
    return daily_prices.CALCULATE(
        abs_low=abs(low), round_low=round(low, 2), round_zero=round(low)
    )


def years_months_days_hours_datediff():
    y1_datetime = datetime.datetime(2025, 5, 2, 11, 00, 0)
    return (
        transactions.WHERE((YEAR(date_time) < 2025) & (MONTH(date_time) > 3))
        .CALCULATE(
            x=date_time,
            y1=y1_datetime,
            years_diff=DATEDIFF("years", date_time, y1_datetime),
            c_years_diff=DATEDIFF("YEARS", date_time, y1_datetime),
            c_y_diff=DATEDIFF("Y", date_time, y1_datetime),
            y_diff=DATEDIFF("y", date_time, y1_datetime),
            months_diff=DATEDIFF("months", date_time, y1_datetime),
            c_months_diff=DATEDIFF("MONTHS", date_time, y1_datetime),
            mm_diff=DATEDIFF("mm", date_time, y1_datetime),
            days_diff=DATEDIFF("days", date_time, y1_datetime),
            c_days_diff=DATEDIFF("DAYS", date_time, y1_datetime),
            c_d_diff=DATEDIFF("D", date_time, y1_datetime),
            d_diff=DATEDIFF("d", date_time, y1_datetime),
            hours_diff=DATEDIFF("hours", date_time, y1_datetime),
            c_hours_diff=DATEDIFF("HOURS", date_time, y1_datetime),
            c_h_diff=DATEDIFF("H", date_time, y1_datetime),
        )
        .TOP_K(30, by=x.ASC())
    )


def minutes_seconds_datediff():
    y_datetime = datetime.datetime(2023, 4, 3, 13, 16, 30)
    return (
        transactions.WHERE(YEAR(date_time) <= 2024)
        .CALCULATE(
            x=date_time,
            y=y_datetime,
            minutes_diff=DATEDIFF("m", date_time, y_datetime),
            seconds_diff=DATEDIFF("s", date_time, y_datetime),
        )
        .TOP_K(30, by=x.DESC())
    )


def simple_week_sampler_tpch():
    x_dt = datetime.datetime(2025, 3, 10, 11, 00, 0)
    y_dt = datetime.datetime(2025, 3, 14, 11, 00, 0)
    y_dt2 = datetime.datetime(2025, 3, 15, 11, 00, 0)
    y_dt3 = datetime.datetime(2025, 3, 16, 11, 00, 0)
    y_dt4 = datetime.datetime(2025, 3, 17, 11, 00, 0)
    y_dt5 = datetime.datetime(2025, 3, 18, 11, 00, 0)
    y_dt6 = datetime.datetime(2025, 3, 19, 11, 00, 0)
    y_dt7 = datetime.datetime(2025, 3, 20, 11, 00, 0)
    y_dt8 = datetime.datetime(2025, 3, 21, 11, 00, 0)

    return TPCH.CALCULATE(
        weeks_diff=DATEDIFF("weeks", x_dt, y_dt),
        sow1=DATETIME(y_dt, "start of week"),
        sow2=DATETIME(y_dt2, "start of week"),
        sow3=DATETIME(y_dt3, "start of week"),
        sow4=DATETIME(y_dt4, "start of week"),
        sow5=DATETIME(y_dt5, "start of week"),
        sow6=DATETIME(y_dt6, "start of week"),
        sow7=DATETIME(y_dt7, "start of week"),
        sow8=DATETIME(y_dt8, "start of week"),
        dayname1=DAYNAME(y_dt),
        dayname2=DAYNAME(y_dt2),
        dayname3=DAYNAME(y_dt3),
        dayname4=DAYNAME(y_dt4),
        dayname5=DAYNAME(y_dt5),
        dayname6=DAYNAME(y_dt6),
        dayname7=DAYNAME(y_dt7),
        dayname8=DAYNAME(y_dt8),
        dayofweek1=DAYOFWEEK(y_dt),
        dayofweek2=DAYOFWEEK(y_dt2),
        dayofweek3=DAYOFWEEK(y_dt3),
        dayofweek4=DAYOFWEEK(y_dt4),
        dayofweek5=DAYOFWEEK(y_dt5),
        dayofweek6=DAYOFWEEK(y_dt6),
        dayofweek7=DAYOFWEEK(y_dt7),
        dayofweek8=DAYOFWEEK(y_dt8),
    )


def transaction_week_sampler():
    return transactions.WHERE(
        (YEAR(date_time) < 2025) & (DAY(date_time) > 1)
    ).CALCULATE(
        date_time,
        sow=DATETIME(date_time, "start of week"),
        dayname=DAYNAME(date_time),
        dayofweek=DAYOFWEEK(date_time),
    )


def week_offset():
    return transactions.WHERE(
        (YEAR(date_time) < 2025) & (DAY(date_time) > 1)
    ).CALCULATE(
        date_time,
        week_adj1=DATETIME(date_time, "1 week"),
        week_adj2=DATETIME(date_time, "-1 week"),
        week_adj3=DATETIME(date_time, "1 h", "2 w"),
        week_adj4=DATETIME(date_time, "-1 s", "2 w"),
        week_adj5=DATETIME(date_time, "1 d", "2 w"),
        week_adj6=DATETIME(date_time, "-1 m", "2 w"),
        week_adj7=DATETIME(date_time, "1 mm", "2 w"),
        week_adj8=DATETIME(date_time, "1 y", "2 w"),
    )


def datediff():
    y1_datetime = datetime.datetime(2025, 5, 2, 11, 00, 0)
    y_datetime = datetime.datetime(2023, 4, 3, 13, 16, 30)
    return (
        transactions.WHERE((YEAR(date_time) < 2025))
        .CALCULATE(
            x=date_time,
            y1=y1_datetime,
            y=y_datetime,
            years_diff=DATEDIFF("years", date_time, y1_datetime),
            months_diff=DATEDIFF("months", date_time, y1_datetime),
            days_diff=DATEDIFF("days", date_time, y1_datetime),
            hours_diff=DATEDIFF("hours", date_time, y1_datetime),
            minutes_diff=DATEDIFF("minutes", date_time, y_datetime),
            seconds_diff=DATEDIFF("seconds", date_time, y_datetime),
        )
        .TOP_K(30, by=years_diff.ASC())
    )


def padding_functions():
    return customers.CALCULATE(
        original_name=name,
        ref_rpad=RPAD("Cust0001", 30, "*"),
        ref_lpad=LPAD("Cust0001", 30, "*"),
        right_padded=RPAD(name, 30, "*"),
        left_padded=LPAD(name, 30, "#"),
        truncated_right=RPAD(name, 8, "-"),
        truncated_left=LPAD(name, 8, "-"),
        zero_pad_right=RPAD(name, 0, "."),
        zero_pad_left=LPAD(name, 0, "."),
        right_padded_space=RPAD(name, 30, " "),
        left_padded_space=LPAD(name, 30, " "),
    ).TOP_K(5, by=name.ASC())


def step_slicing():
    return customers.CALCULATE(
        name,
        neg_none_step=name[-2::1],
        pos_none_step=name[3::1],
        none_pos_step=name[:3:1],
        none_neg_step=name[:-2:1],
        pos_pos_step=name[2:4:1],
        pos_neg_step=name[2:-2:1],
        neg_pos_step=name[-12:2:1],
        neg_neg_step=name[-4:-2:1],
        inbetween_chars=name[1:-1:1],
        empty1=name[2:2:1],
        empty2=name[-2:-2:1],
        empty3=name[-2:-4:1],
        empty4=name[4:2:1],
        oob1=name[100:200:1],
        oob2=name[-200:-100:1],
        oob3=name[100::1],
        oob4=name[-200::1],
        oob5=name[:100:1],
        oob6=name[:-200:1],
        oob7=name[100:-200:1],
        oob8=name[-200:100:1],
        oob9=name[100:-1:1],
        oob10=name[-100:-1:1],
        oob11=name[-3:100:1],
        oob12=name[-3:-100:1],
        zero1=name[0:0:1],
        zero2=name[0:1:1],
        zero3=name[-1:0:1],
        zero4=name[1:0:1],
        zero5=name[0:-1:1],
        zero6=name[0:-20:1],
        zero7=name[0:100:1],
        zero8=name[20:0:1],
        zero9=name[-20:0:1],
        wo_step1=name[-2:],
        wo_step2=name[3:],
        wo_step3=name[:3],
        wo_step4=name[:-2],
        wo_step5=name[2:4],
        wo_step6=name[2:-2],
        wo_step7=name[-4:2],
        wo_step8=name[-4:-2],
        wo_step9=name[2:2],
    )


def sign():
    return (
        daily_prices.TOP_K(5, by=(date.ASC(), ticker_id.ASC()))
        .CALCULATE(exp=high - 185)
        .CALCULATE(
            ticker_id,
            exp,
            sign_exp=SIGN(exp),
            sign_neg_exp_a=SIGN(-exp),
            sign_neg_exp_b=SIGN(-1.0 * exp),
            sign_pos=SIGN(13),
            sign_neg=SIGN(-0.5),
            sign_zero=SIGN(0),
            sign_exp_zero=SIGN(0 * exp),
            sign_abs_exp=SIGN(ABS(exp)),
            sign_neg_abs_exp=SIGN(-ABS(exp)),
        )
    )


def find():
    return customers.WHERE(name == "Alex Rodriguez").CALCULATE(
        name,
        idx_Alex=FIND(name, "Alex"),
        idx_Rodriguez=FIND(name, "Rodriguez"),
        idx_bob=FIND(name, "bob"),
        idx_e=FIND(name, "e"),
        idx_space=FIND(name, " "),
        idx_of_R=FIND(name, "R"),
        idx_of_Alex_Rodriguez=FIND(name, "Alex Rodriguez"),
    )


def strip():
    return (
        customers.WHERE(name == "Alex Rodriguez")
        .CALCULATE(
            name,
            alt_name1="  Alex Rodriguez  ",
            alt_name2="aeiAlex Rodriguezaeiou",
            alt_name3=";;Alex Rodriguez;;",
            alt_name4="""
    Alex Rodriguez
        """,  # equivalent to "\n\tAlex Rodriguez\n"
            alt_name5="\r  Alex Rodriguez  \r\n",
        )
        .CALCULATE(
            stripped_name=STRIP(name, "Alex Rodriguez"),
            stripped_name1=STRIP(name),
            stripped_name_with_chars=STRIP(name, "lAez"),
            stripped_alt_name1=STRIP(alt_name1),
            stripped_alt_name2=STRIP(alt_name2, "aeiou"),
            stripped_alt_name3=STRIP(alt_name3, ";"),
            stripped_alt_name4=STRIP(alt_name4),
            stripped_alt_name5=STRIP(alt_name5),
        )
    )


def replace():
    return (
        customers.WHERE(name == "Alex Rodriguez")
        .CALCULATE(
            name,
            empty_string="",
            simple_text="banana",
            overlapping_text="aaa",
            case_sensitive_text="Apple",
            unicode_text="café",
            special_chars="a$b$c",
            same_all="foofoo",
            nested_replace="abcabc",
        )
        .CALCULATE(
            replaced_name=REPLACE(name, "Alex", "Alexander"),
            removed_name=REPLACE(name, "Alex"),
            case_name=REPLACE(name, "alex"),
            replace_empty_text=REPLACE(empty_string, "a", "b"),  # ""
            replace_with_empty_pattern=REPLACE("abc", "", "x"),  # "abc"
            remove_substring=REPLACE("abc", "a", ""),  # "bc"
            empty_all=REPLACE("", "", ""),  # ""
            substring_not_found=REPLACE("hello", "x", "y"),  # "hello"
            overlapping_matches=REPLACE(overlapping_text, "aa", "b"),  # "ba"
            multiple_occurrences=REPLACE("a a a", "a", "b"),  # "b b b"
            case_sensitive=REPLACE(case_sensitive_text, "apple", "orange"),  # "Apple"
            unicode_handling=REPLACE(unicode_text, "é", "e"),  # "cafe"
            special_character_replace=REPLACE(special_chars, "$", ""),  # "abc"
            longer_replacement=REPLACE("x", "x", "xyz"),  # "xyz"
            shorter_replacement=REPLACE("xyzxyz", "xyz", "x"),  # "xx"
            same_value_args=REPLACE(same_all, "foo", "foo"),  # "foofoo"
            nested_like_replace=REPLACE(
                nested_replace, "abc", "abcabc"
            ),  # "abcabcabcabc"
        )
    )


def str_count():
    return (
        customers.WHERE(name == "Alex Rodriguez")
        .CALCULATE(
            name,
            char_substring="e",
            char_substring_2="f",
            lower_lastname="rodriguez",
            lastname="Rodriguez",
            empty_string="",
            space=" ",
            special_chars="$@!%",
            numbers="123",
        )
        .CALCULATE(  # cases
            count_letter=STRCOUNT(name, char_substring),
            not_in_letter=STRCOUNT(name, char_substring_2),
            count_lastname=STRCOUNT(name, lastname),
            count_sensitive_lastname=STRCOUNT(name, lower_lastname),
            count_empty=STRCOUNT(name, empty_string),
            all_empty=STRCOUNT(empty_string, empty_string),
            first_empty=STRCOUNT(empty_string, name),
            count_numbers=STRCOUNT("123456789", numbers),
            count_char_numbers=STRCOUNT("Alex123Rodrigez12", "12"),
            no_occurence=STRCOUNT(name, "Luis"),
            count_spaces=STRCOUNT(name, space),
            space_arround=STRCOUNT(" Hello world ", space),
            count_special_chars=STRCOUNT("Hello $@!%", special_chars),
            no_overlapping=STRCOUNT("aaaa", "aa"),
            no_overlapping_2=STRCOUNT("ababab", "aba"),
            entire_string_match=STRCOUNT(name, name),
            longer_substring=STRCOUNT(lastname, name),
        )
    )


def get_part_multiple():
    k = INTEGER(_id[1:])
    return (
        customers.WHERE(k <= 4)
        .CALCULATE(
            k,
            p1=GETPART(name, " ", k),
            p2=GETPART(name, " ", -k),
            p3=GETPART(email, ".", k),
            p4=GETPART(email, ".", -k),
            p5=GETPART(phone, "-", k),
            p6=GETPART(phone, "-", -k),
            p7=GETPART(postal_code, "00", k),
            p8=GETPART(postal_code, "00", -k),
            p9=GETPART(name, "!", k),
            p10=GETPART(name, "@", -k),
            p11=GETPART(name, "aa", k),
            p12=GETPART(name, "#$*", -k),
            p13=GETPART(name, "", k),
            p14=GETPART("", " ", k),
            p15=GETPART(name, " ", 0),
            p16=GETPART(state, state, k),
            p17=GETPART(GETPART(phone, "-", 1), "5", k),
            p18=GETPART(postal_code, "0", k),
        )
        .ORDER_BY(k.ASC())
    )


def get_part_single():
    return customers.WHERE(name == "Alex Rodriguez").CALCULATE(
        last_name=GETPART(name, " ", -1)
    )


def extract_colors():
    return parts.CALCULATE(
        key,
        c1=UPPER(GETPART(name, " ", 1)),
        c2=UPPER(GETPART(name, " ", 2)),
        c3=UPPER(GETPART(name, " ", 3)),
        c4=UPPER(GETPART(name, " ", 4)),
        c5=UPPER(GETPART(name, " ", 5)),
        c6=UPPER(GETPART(name, " ", 6)),
    ).TOP_K(5, by=key.ASC())


def singular1():
    # Singular in CALCULATE & WHERE
    nation_4 = nations.WHERE(key == 4).SINGULAR()
    return regions.CALCULATE(name, nation_4_name=nation_4.name)


def singular2():
    # Singular in CALCULATE & WHERE with multiple SINGULARs
    return nations.CALCULATE(
        name,
        okey=customers.WHERE(key == 1)
        .SINGULAR()
        .orders.WHERE(key == 454791)
        .SINGULAR()
        .key,
    )


def singular3():
    # Singular in ORDER_BY
    # Finds the names of the first 5 customers alphabetically, and sorts them
    # by the date of the most expensive order they ever made.
    return (
        customers.TOP_K(5, by=name.ASC())
        .CALCULATE(name)
        .ORDER_BY(
            orders.WHERE(RANKING(by=total_price.DESC(), per="customers") == 1)
            .SINGULAR()
            .order_date.ASC(na_pos="last")
        )
    )


def singular4():
    # Singular in TOP_K
    # Finds the names of the first 5 customers from nation #6
    # by the date of the most expensive high-priority order they ever made.
    return (
        customers.WHERE(nation_key == 6)
        .TOP_K(
            5,
            by=DEFAULT_TO(
                orders.WHERE(order_priority == "1-URGENT")
                .WHERE(RANKING(by=total_price.DESC(), per="customers") == 1)
                .SINGULAR()
                .order_date,
                datetime.date(2000, 1, 1),
            ).ASC(na_pos="last"),
        )
        .CALCULATE(name)
    )


def singular5():
    # Find the ship date of the most expensive line item per each container
    # presented in parts (breaking ties in favor of the smaller ship date).
    # Find the 5 containers with the earliest such date, breaking ties
    # alphabetically. For the purpose of this question, only shipments made by
    # rail without tax and for parts from Brand#13.
    top_containers = parts.WHERE(brand == "Brand#13").PARTITION(
        name="containers",
        by=container,
    )
    highest_price_line = (
        parts.lines.WHERE((ship_mode == "RAIL") & (tax == 0))
        .WHERE(
            RANKING(by=(extended_price.DESC(), ship_date.ASC()), per="containers") == 1
        )
        .SINGULAR()
    )
    return (
        top_containers.WHERE(HAS(highest_price_line))
        .CALCULATE(
            container,
            highest_price_ship_date=highest_price_line.ship_date,
        )
        .TOP_K(5, by=(highest_price_ship_date.ASC(), container.ASC()))
    )


def singular6():
    # For each customer in nation #4, what is the first part they received in
    # an order handled by clerk #17, and the nation it came from (breaking ties
    # in favor of the one with the largest revenue)? Include the 5 customers
    # with the earliest such received parts (breaking ties alphabetically by
    # customer name).
    revenue = extended_price * (1 - discount)
    lq = (
        orders.WHERE(clerk == "Clerk#000000017")
        .lines.CALCULATE(receipt_date)
        .WHERE(RANKING(by=(receipt_date.ASC(), revenue.DESC()), per="customers") == 1)
        .SINGULAR()
        .supplier.nation.CALCULATE(nation_name=name)
    )
    selected_customers = customers.WHERE((nation_key == 4) & HAS(lq))
    return selected_customers.CALCULATE(name, lq.receipt_date, lq.nation_name).TOP_K(
        5, by=(receipt_date.ASC(), name.ASC())
    )


def singular7():
    # For each supplier in nation #20, what is the most popular part (by # of
    # purchases) they supplied in 1994 (breaking ties alphabetically by part
    # name)? Include the 5 suppliers with the highest number of purchases along
    # with part name, and number of orders (breaking ties alphabetically by
    # supplier name). Only consider parts from Brand#13.
    best_part = (
        supply_records.WHERE(part.brand == "Brand#13")
        .CALCULATE(
            n_orders=COUNT(lines.WHERE(YEAR(ship_date) == 1994)),
            part_name=part.name,
        )
        .WHERE(RANKING(by=(n_orders.DESC(), part_name.ASC()), per="suppliers") == 1)
        .SINGULAR()
    )
    return (
        suppliers.WHERE(nation_key == 20)
        .CALCULATE(
            supplier_name=name,
            part_name=best_part.part_name,
            n_orders=best_part.n_orders,
        )
        .TOP_K(5, by=(n_orders.DESC(), supplier_name.ASC()))
    )


def quarter_function_test():
    return TPCH.CALCULATE(
        QUARTER("2023-01-15"),  # Q1
        QUARTER("2023-02-28"),  # Q1
        QUARTER("2023-03-31"),  # Q1
        QUARTER("2023-04-01"),  # Q2
        QUARTER("2023-05-15"),  # Q2
        QUARTER("2023-06-30"),  # Q2
        QUARTER("2023-07-01"),  # Q3
        QUARTER("2023-08-15"),  # Q3
        QUARTER("2023-09-30"),  # Q3
        QUARTER("2023-10-01"),  # Q4
        QUARTER("2023-11-15"),  # Q4
        QUARTER("2023-12-31"),  # Q4
        QUARTER(pd.Timestamp("2024-02-29 12:30:45")),  # Q1 (leap year)
        # Testing start of quarter for different months
        q1_jan=DATETIME(
            "2023-01-15 12:30:45", "start of quarter"
        ),  # Should be 2023-01-01
        q1_feb=DATETIME(
            "2023-02-28 12:30:45", "start of quarter"
        ),  # Should be 2023-01-01
        q1_mar=DATETIME("2023-03-31", "start of quarter"),  # Should be 2023-01-01
        q2_apr=DATETIME("2023-04-01", "start of quarter"),  # Should be 2023-04-01
        q2_may=DATETIME(
            "2023-05-15 12:30:45", "start of quarter"
        ),  # Should be 2023-04-01
        q2_jun=DATETIME(
            "2023-06-30 12:30:45", "start of quarter"
        ),  # Should be 2023-04-01
        q3_jul=DATETIME(
            "2023-07-01 12:30:45", "start of quarter"
        ),  # Should be 2023-07-01
        q3_aug=DATETIME("2023-08-15", "start of quarter"),  # Should be 2023-07-01
        q3_sep=DATETIME("2023-09-30", "start of quarter"),  # Should be 2023-07-01
        q4_oct=DATETIME("2023-10-01", "start of quarter"),  # Should be 2023-10-01
        q4_nov=DATETIME("2023-11-15", "start of quarter"),  # Should be 2023-10-01
        q4_dec=DATETIME("2023-12-31", "start of quarter"),  # Should be 2023-10-01
        # Testing with different aliases for 'start of quarter'
        ts_q1=DATETIME(pd.Timestamp("2024-02-29 12:30:45"), "start of quarter"),
        alias1=DATETIME("2023-05-15", "START OF QUARTER"),
        alias2=DATETIME("2023-08-15", "Start Of Quarter"),
        alias3=DATETIME("2023-11-15", "\n  Start  Of\tQuarter\n\n"),
        alias4=DATETIME("2023-02-15", "\tSTART\tOF\tquarter\t"),
        # Testing chained operations
        chain1=DATETIME("2023-05-15", "start of quarter", "+1 day", "+2 hours"),
        chain2=DATETIME("2023-08-15", "start of quarter", "start of day"),
        # Oct 1 from previous quarter
        chain3=DATETIME("2023-11-15", "-1 month", "start of quarter"),
        plus_1q=DATETIME("2023-01-15 12:30:45", "+1 quarter"),  # Should be 2023-04-15
        plus_2q=DATETIME("2023-01-15 12:30:45", "+2 quarters"),  # Should be 2023-07-15
        plus_3q=DATETIME("2023-01-15", "+3 quarters"),  # Should be 2023-10-15
        minus_1q=DATETIME("2023-01-15 12:30:45", "-1 quarter"),  # Should be 2022-10-15
        minus_2q=DATETIME("2023-01-15 12:30:45", "-2 quarters"),  # Should be 2022-07-15
        minus_3q=DATETIME("2023-01-15", "-3 quarters"),  # Should be 2022-04-15
        # Testing with different syntax for quarter offsets
        syntax1=DATETIME("2023-05-15", " +1 QUARTER "),
        syntax2=DATETIME("2023-08-15", "+2 Q"),
        syntax3=DATETIME("2023-11-15", " \n +\t3 \nQuarters \n\r "),
        syntax4=DATETIME("2023-02-15", "\t-\t2\tq\t"),
        # Basic quarter differences within the same year
        q_diff1=DATEDIFF("quarter", "2023-01-15", "2023-04-15"),  # 1 quarter
        q_diff2=DATEDIFF("quarter", "2023-01-15", "2023-07-15"),  # 2 quarters
        q_diff3=DATEDIFF("quarter", "2023-01-15", "2023-10-15"),  # 3 quarters
        q_diff4=DATEDIFF("quarter", "2023-01-15", "2023-12-31"),  # 3 quarters
        # Quarter differences across year boundaries
        q_diff5=DATEDIFF("quarter", "2023-01-15", "2024-01-15"),  # 4 quarters
        q_diff6=DATEDIFF("quarter", "2023-01-15", "2024-04-15"),  # 5 quarters
        q_diff7=DATEDIFF("quarter", "2022-10-15", "2024-04-15"),  # 6 quarters
        q_diff8=DATEDIFF("quarter", "2020-01-01", "2025-01-01"),  # 20 quarters
        # Negative quarter differences (earlier end date)
        q_diff9=DATEDIFF("quarter", "2023-04-15", "2023-01-15"),  # -1 quarter
        q_diff10=DATEDIFF("quarter", "2024-01-15", "2023-01-15"),  # -4 quarters
        # Testing with partial quarters (should still count as crossing a quarter boundary)
        q_diff11=DATEDIFF("quarter", "2023-03-31", "2023-04-01"),  # 1 quarter
        q_diff12=DATEDIFF("quarter", "2023-12-31", "2024-01-01"),  # 1 quarter
    )


def order_quarter_test():
    return (
        orders.WHERE(YEAR(order_date) == 1995)
        .TOP_K(1, by=order_date.ASC())
        .CALCULATE(
            order_date,
            quarter=QUARTER(order_date),
            quarter_start=DATETIME(order_date, "start of quarter"),
            next_quarter=DATETIME(order_date, "+1 quarter"),
            prev_quarter=DATETIME(order_date, "-1 quarter"),
            two_quarters_ahead=DATETIME(order_date, "+2 quarters"),
            two_quarters_behind=DATETIME(order_date, "-2 quarters"),
            quarters_since_1995=DATEDIFF("quarter", "1995-01-01", order_date),
            quarters_until_2000=DATEDIFF("quarter", order_date, "2000-01-01"),
            same_quarter_prev_year=DATETIME(order_date, "-4 quarters"),
            same_quarter_next_year=DATETIME(order_date, "+4 quarters"),
        )
    )


def simple_int_float_string_cast():
    # String format specifiers for date/time with a static datetime
    # Using a specific date: 2023-07-15 14:30:45
    # static_date = DATETIME("2023-07-15 14:30:45")
    return TPCH.CALCULATE(
        i1=INTEGER(1),
        i2=INTEGER(2.2),
        i3=INTEGER("3"),
        i4=INTEGER("4.3"),
        i5=INTEGER("-5.888"),
        i6=INTEGER(-6.0),
        f1=FLOAT(1.0),
        f2=FLOAT(2.2),
        f3=FLOAT("3"),
        f4=FLOAT("4.3"),
        f5=FLOAT("-5.888"),
        f6=FLOAT(-6.0),
        f7=FLOAT(0.0),
        s1=STRING(1),
        s2=STRING(2.2),
        s3=STRING("3"),
        s4=STRING("4.3"),
        s5=STRING("-5.888"),
        s6=STRING(-6.1),
        s7=STRING(0.1),
        s8=STRING("0.0"),
        s9=STRING("abc def"),
    )


def string_format_specifiers_sqlite():
    # String format specifiers for date/time with a static datetime
    # Works for SQLite versions >= v3.43.2
    # Using a specific date: 2023-07-15 14:30:45
    static_date = pd.Timestamp("2023-07-15 14:30:45")
    return TPCH.CALCULATE(
        # day of month: 01-31
        d1=STRING(static_date, "%d"),
        # day of month without leading zero: 1-31
        d2=STRING(DATETIME("2023-07-15 14:30:45"), "%e"),
        # fractional seconds: SS.SSS
        d3=STRING(DATETIME("2023-07-15 14:30:45"), "%f"),
        # ISO 8601 date: YYYY-MM-DD
        d4=STRING(DATETIME("2023-07-15 14:30:45"), "%F"),
        # hour: 00-24
        d5=STRING(static_date, "%H"),
        # hour for 12-hour clock: 01-12
        d6=STRING(static_date, "%I"),
        # day of year: 001-366
        d7=STRING(static_date, "%j"),
        # Julian day number (fractional)
        d8=STRING(static_date, "%J"),
        # hour without leading zero: 0-24
        d9=STRING(static_date, "%k"),
        # %I without leading zero: 1-12
        d10=STRING(static_date, "%l"),
        # month: 01-12
        d11=STRING(static_date, "%m"),
        # minute: 00-59
        d12=STRING(static_date, "%M"),
        # "AM" or "PM" depending on the hour
        d13=STRING(static_date, "%p"),
        # "am" or "pm" depending on the hour
        d14=STRING(static_date, "%P"),
        # ISO 8601 time: HH:MM
        d15=STRING(static_date, "%R"),
        # seconds since 1970-01-01
        d16=STRING(static_date, "%s"),
        # seconds: 00-59
        d17=STRING(static_date, "%S"),
        # ISO 8601 time: HH:MM:SS
        d18=STRING(static_date, "%T"),
        # day of week 1-7 with Monday==1
        d19=STRING(static_date, "%u"),
        # day of week 0-6 with Sunday==0
        d20=STRING(static_date, "%w"),
        # week of year (00-53)
        d21=STRING(static_date, "%W"),
        # year: 0000-9999
        d22=STRING(static_date, "%Y"),
        # month-day-year
        d23=STRING(static_date, "%m-%d-%Y"),
    )


def string_format_specifiers_mysql():
    # String format specifiers for date/time with a static datetime
    # Works for MySQL versions >= v8.0.31
    # Using a specific date: 2023-07-15 14:30:45
    static_date = pd.Timestamp("2023-07-15 14:30:45")
    return TPCH.CALCULATE(
        # Abbreviated weekday name: Sun-Sat
        d1=STRING(static_date, "%a"),
        # Abbreviated month name: Jan-Dec
        d2=STRING(static_date, "%b"),
        # Month numeric (1-12)
        d3=STRING(static_date, "%c"),
        # Day of the month with English suffix: 1st, 2nd, 3rd, 4th
        d4=STRING(static_date, "%D"),
        # day of month: 00-31
        d5=STRING(static_date, "%d"),
        # day of month without leading zero: 0-31
        d6=STRING(static_date, "%e"),
        # Microseconds (000000-999999)
        d7=STRING(static_date, "%f"),
        # Hour (00-23)
        d8=STRING(static_date, "%H"),
        # Hour (01-12)
        d9=STRING(static_date, "%h"),
        # Hour (1-12)
        d10=STRING(static_date, "%I"),
        # Minutes (00-59)
        d11=STRING(static_date, "%i"),
        # Day of year (001-366)
        d12=STRING(static_date, "%j"),
        # Hour (0-23)
        d13=STRING(static_date, "%k"),
        # Hour (1-12)
        d14=STRING(static_date, "%l"),
        # Month name
        d15=STRING(static_date, "%M"),
        # Month numeric (01-12)
        d16=STRING(static_date, "%m"),
        # AM or PM
        d17=STRING(static_date, "%p"),
        # Time, 12-hour (hh:mm:ss followed by AM or PM)
        d18=STRING(static_date, "%r"),
        # Seconds (00-59)
        d19=STRING(static_date, "%S"),
        # Seconds since Unix epoch (1970-01-01 00:00:00
        d20=STRING(static_date, "%s"),
        # Time, 24-hour (hh:mm:ss)
        d21=STRING(static_date, "%T"),
        # Week (00..53), where Sunday is the first day of the week; WEEK() mode 0
        d22=STRING(static_date, "%U"),
        # Week (00..53), where Monday is the first day of the week; WEEK() mode 1
        d23=STRING(static_date, "%u"),
        # Week (01..53), where Sunday is the first day of the week; WEEK() mode 2; used with %X
        d24=STRING(static_date, "%V"),
        # Week (01..53), where Monday is the first day of the week; WEEK() mode 3; used with %x
        d25=STRING(static_date, "%v"),
        # Weekday name (Sunday..Saturday)
        d26=STRING(static_date, "%W"),
        # Day of the week (0=Sunday..6=Saturday)
        d27=STRING(static_date, "%w"),
        # Year for the week where Sunday is the first day of the week, numeric,
        # four digits; used with %V
        d28=STRING(static_date, "%X"),
        # Year for the week where Monday is the first day of the week, numeric,
        # four digits; used with %v
        d29=STRING(static_date, "%x"),
        # Year, numeric, four digits
        d30=STRING(static_date, "%Y"),
        # Year, numeric, two digits
        d31=STRING(static_date, "%y"),
        # ISO 8601 date: YYYY-MM-DD
        d32=STRING(static_date, "%Y-%m-%d"),
        # ISO 8601 time: HH:MM
        d33=STRING(static_date, "%H:%i"),
    )


def string_format_specifiers_postgres():
    # String format specifiers for date/time with a static datetime
    # Works for Postgres
    # Using a specific date: 2023-07-15 14:30:45
    static_date = pd.Timestamp("2023-07-15 14:30:45")
    return TPCH.CALCULATE(
        # hour of day (01–12)
        h1=STRING(static_date, "HH"),
        # hour of day (01–12)
        h2=STRING(static_date, "HH12"),
        # hour of day (00–23)
        h3=STRING(static_date, "HH24"),
        # minute (00–59)
        m1=STRING(static_date, "MI"),
        # second (00–59)
        s1=STRING(static_date, "SS"),
        # millisecond (000–999)
        ms1=STRING(static_date, "MS"),
        # microsecond (000000–999999)
        us1=STRING(static_date, "US"),
        # tenth of second (0–9)
        ff1=STRING(static_date, "FF1"),
        # hundredth of second (00–99)
        ff2=STRING(static_date, "FF2"),
        # millisecond (000–999)
        ff3=STRING(static_date, "FF3"),
        # tenth of a millisecond (0000–9999)
        ff4=STRING(static_date, "FF4"),
        # hundredth of a millisecond (00000–99999)
        ff5=STRING(static_date, "FF5"),
        # microsecond (000000–999999)
        ff6=STRING(static_date, "FF6"),
        # seconds past midnight (0–86399)
        ssss1=STRING(static_date, "SSSS"),
        # seconds past midnight (0–86399)
        ssss2=STRING(static_date, "SSSSS"),
        # AM / PM (no periods)
        am1=STRING(static_date, "AM"),
        # am / pm (lowercase)
        am2=STRING(static_date, "am"),
        # A.M. / P.M. (with periods)
        am3=STRING(static_date, "A.M."),
        # a.m. / p.m. (with periods)
        am4=STRING(static_date, "a.m."),
        # year with comma (4+ digits)
        y1=STRING(static_date, "Y,YYY"),
        # year (4+ digits)
        y2=STRING(static_date, "YYYY"),
        # last 3 digits of year
        y3=STRING(static_date, "YYY"),
        # last 2 digits of year
        y4=STRING(static_date, "YY"),
        # last digit of year
        y5=STRING(static_date, "Y"),
        # ISO week-numbering year
        iy1=STRING(static_date, "IYYY"),
        # last 3 digits of ISO year
        iy2=STRING(static_date, "IYY"),
        # last 2 digits of ISO year
        iy3=STRING(static_date, "IY"),
        # last digit of ISO year
        iy4=STRING(static_date, "I"),
        # BC / AD (no periods)
        era1=STRING(static_date, "AD"),
        # B.C. / A.D. (with periods)
        era2=STRING(static_date, "A.D."),
        # full upper-case month name (blank-padded)
        mon1=STRING(static_date, "MONTH"),
        # full capitalized month name (blank-padded)
        mon2=STRING(static_date, "Month"),
        # full lower-case month name (blank-padded)
        mon3=STRING(static_date, "month"),
        # abbreviated upper-case month name
        mon4=STRING(static_date, "MON"),
        # abbreviated capitalized month name
        mon5=STRING(static_date, "Mon"),
        # abbreviated lower-case month name
        mon6=STRING(static_date, "mon"),
        # month number (01–12)
        mon7=STRING(static_date, "MM"),
        # full upper-case day name (blank-padded)
        day1=STRING(static_date, "DAY"),
        # full capitalized day name (blank-padded)
        day2=STRING(static_date, "Day"),
        # full lower-case day name (blank-padded)
        day3=STRING(static_date, "day"),
        # abbreviated upper-case day name
        day4=STRING(static_date, "DY"),
        # abbreviated capitalized day name
        day5=STRING(static_date, "Dy"),
        # abbreviated lower-case day name
        day6=STRING(static_date, "dy"),
        # day of year (001–366)
        doy1=STRING(static_date, "DDD"),
        # day of ISO year (001–371)
        doy2=STRING(static_date, "IDDD"),
        # day of month (01–31)
        dom1=STRING(static_date, "DD"),
        # day of week, Sunday (1) to Saturday (7)
        dow1=STRING(static_date, "D"),
        # ISO day of week, Monday (1) to Sunday (7)
        dow2=STRING(static_date, "ID"),
        # week of month (1–5)
        wom1=STRING(static_date, "W"),
        # week of year (1–53)
        woy1=STRING(static_date, "WW"),
        # ISO week of year (01–53)
        woy2=STRING(static_date, "IW"),
        # century (2 digits)
        c1=STRING(static_date, "CC"),
        # Julian Date
        j1=STRING(static_date, "J"),
        # quarter
        q1=STRING(static_date, "Q"),
        # month in Roman numerals (upper-case)
        rm1=STRING(static_date, "RM"),
        # month in Roman numerals (lower-case)
        rm2=STRING(static_date, "rm"),
        # time-zone abbreviation (upper-case)
        tz1=STRING(static_date, "TZ"),
        # time-zone abbreviation (lower-case)
        tz2=STRING(static_date, "tz"),
        # time-zone hours
        tz3=STRING(static_date, "TZH"),
        # time-zone minutes
        tz4=STRING(static_date, "TZM"),
        # time-zone offset from UTC
        tz5=STRING(static_date, "OF"),
    )


def string_format_specifiers_snowflake():
    # String format specifiers for date/time with a static datetime
    # Works for Snowflake
    # Using a specific date: 2023-07-15 14:30:45
    static_date = pd.Timestamp("2023-07-15 14:30:45")
    return TPCH.CALCULATE(
        # four-digit year
        d1=STRING(static_date, "YYYY"),
        # last two digits of the year
        d2=STRING(static_date, "YY"),
        # two-digit month (01–12)
        d3=STRING(static_date, "MM"),
        # abbreviated month name
        d4=STRING(static_date, "Mon"),
        # full month name
        d5=STRING(static_date, "MMMM"),
        # two-digit day of month (01–31)
        d6=STRING(static_date, "DD"),
        # abbreviated day of week
        d7=STRING(static_date, "DY"),
        # full day of week
        d8=STRING(static_date, "DYDY"),
        # hour in 24-hour format (00–23)
        d9=STRING(static_date, "HH24"),
        # hour in 12-hour format (01–12)
        d10=STRING(static_date, "HH12"),
        # minute (00–59)
        d11=STRING(static_date, "MI"),
        # second (00–59)
        d12=STRING(static_date, "SS"),
        # meridian indicator
        d13=STRING(static_date, "PM"),
        # fractional seconds (up to 9 digits)
        d14=STRING(static_date, ".FF"),
        # timezone hour and minute
        d15=STRING(static_date, "TZH:TZM"),
    )


def string_format_specifiers_oracle():
    # String format specifiers for date/time with a static datetime
    # Works for Oracle TO_CHAR
    # Using a specific date: 2023-07-15 14:30:45
    static_date = pd.Timestamp("2023-07-15 14:30:45")
    return TPCH.CALCULATE(
        # ===== YEAR =====
        d1=STRING(static_date, "YYYY"),  # four-digit year
        d2=STRING(static_date, "YY"),  # last two digits of year
        d3=STRING(static_date, "RR"),  # 2-digit year with century logic
        # ===== MONTH =====
        d4=STRING(static_date, "MM"),  # month number (01–12)
        d5=STRING(static_date, "MON"),  # abbreviated month name
        d6=STRING(static_date, "MONTH"),  # full month name (space-padded)
        d7=STRING(static_date, "Q"),  # quarter (1–4)
        # ===== DAY =====
        d8=STRING(static_date, "DD"),  # day of month (01–31)
        d9=STRING(static_date, "DDD"),  # day of year (001–366)
        d10=STRING(static_date, "D"),  # day of week (1–7, NLS dependent)
        d11=STRING(static_date, "DY"),  # abbreviated day name
        d12=STRING(static_date, "DAY"),  # full day name (space-padded)
        # ===== WEEK =====
        d13=STRING(static_date, "W"),  # week of month (1–5)
        d14=STRING(static_date, "WW"),  # week of year (1–53)
        d15=STRING(static_date, "IW"),  # ISO week number (01–53)
        # ===== TIME =====
        d16=STRING(static_date, "HH24"),  # hour (00–23)
        d17=STRING(static_date, "HH12"),  # hour (01–12)
        d18=STRING(static_date, "MI"),  # minute (00–59)
        d19=STRING(static_date, "SS"),  # second (00–59)
        d20=STRING(static_date, "AM"),  # meridian indicator (AM/PM)
    )


def string_format_specifiers_databricks():
    # String format specifiers for date/time with a static datetime
    # Works for Databricks (Spark SQL DATE_FORMAT)
    # Using a specific date: 2023-07-15 14:30:45
    static_date = pd.Timestamp("2023-07-15 14:30:45")
    return TPCH.CALCULATE(
        # four-digit year
        d1=STRING(static_date, "yyyy"),
        # last two digits of the year
        d2=STRING(static_date, "yy"),
        # two-digit month (01–12)
        d3=STRING(static_date, "MM"),
        # abbreviated month name
        d4=STRING(static_date, "MMM"),
        # full month name
        d5=STRING(static_date, "MMMM"),
        # two-digit day of month (01–31)
        d6=STRING(static_date, "dd"),
        # abbreviated day of week
        d7=STRING(static_date, "EEE"),
        # full day of week
        d8=STRING(static_date, "EEEE"),
        # hour in 24-hour format (00–23)
        d9=STRING(static_date, "HH"),
        # hour in 12-hour format (01–12)
        d10=STRING(static_date, "hh"),
        # minute (00–59)
        d11=STRING(static_date, "mm"),
        # second (00–59)
        d12=STRING(static_date, "ss"),
        # meridian indicator
        d13=STRING(static_date, "a"),
        # fractional seconds (microseconds)
        d14=STRING(static_date, ".SSSSSS"),
        # timezone offset
        d15=STRING(static_date, "XXX"),
    )


def string_format_specifiers_bodosql():
    # String format specifiers for date/time with a static datetime
    # Works for BodoSQL
    # Using a specific date: 2023-07-15 14:30:45
    static_date = pd.Timestamp("2023-07-15 14:30:45")
    return TPCH.CALCULATE(
        # four-digit year
        d1=STRING(static_date, "YYYY"),
        # last two digits of the year
        d2=STRING(static_date, "YY"),
        # two-digit month (01–12)
        d3=STRING(static_date, "MM"),
        # abbreviated month name
        d4=STRING(static_date, "Mon"),
        # full month name
        d5=STRING(static_date, "MMMM"),
        # two-digit day of month (01–31)
        d6=STRING(static_date, "DD"),
        # abbreviated day of week
        d7=STRING(static_date, "DY"),
        # hour in 24-hour format (00–23)
        d9=STRING(static_date, "HH24"),
        # hour in 12-hour format (01–12)
        d10=STRING(static_date, "HH12"),
        # minute (00–59)
        d11=STRING(static_date, "MI"),
        # second (00–59)
        d12=STRING(static_date, "SS"),
        # meridian indicator
        d13=STRING(static_date, "PM"),
    )


def part_reduced_size():
    # What are the top 5 line items with the highest discounts
    # on parts with the lowest retail prices casted to integers?
    # Include the part name, the reduced size, the retail price, the discount,
    # and the date in day-month-year, month/day, and AM/PM format.
    return (
        parts.CALCULATE(
            reduced_size=FLOAT(size / 2.5),
            retail_price_int=INTEGER(retail_price),
            message=JOIN_STRINGS(
                "",
                "old size: ",
                STRING(size),
            ),
        )
        .TOP_K(2, by=retail_price_int.ASC())
        .lines.CALCULATE(
            reduced_size,
            retail_price_int,
            message,
            discount,
            # day-month-year: 15-07-2023
            date_dmy=STRING(receipt_date, "%d-%m-%Y"),
            # month/day: 07/15
            date_md=STRING(receipt_date, "%m/%d"),
            # AM or PM
            am_pm=STRING(receipt_date, "%H:%M%p"),
        )
        .TOP_K(5, by=(discount.DESC(), date_dmy.ASC()))
    )


def simple_smallest_or_largest():
    return TPCH.CALCULATE(
        s1=SMALLEST(20, 10),
        s2=SMALLEST(20, 20),
        s3=SMALLEST(20, 10, 0),
        s4=SMALLEST(20, 10, 10, -1, -2, 100, -200),
        s5=SMALLEST(20, 10, None, 100, 200),
        s6=SMALLEST(20.22, 10.22, -0.34),
        s7=SMALLEST(
            datetime.datetime(2025, 1, 1),
            datetime.datetime(2024, 1, 1),
            datetime.datetime(2023, 1, 1),
        ),
        s8=SMALLEST("", "alphabet soup", "Hello World"),
        s9=SMALLEST(None, "alphabet soup", "Hello World"),
        l1=LARGEST(20, 10),
        l2=LARGEST(20, 20),
        l3=LARGEST(20, 10, 0),
        l4=LARGEST(20, 10, 10, -1, -2, 100, -200, 300),
        l5=LARGEST(20, 10, None, 100, 200),
        l6=LARGEST(20.22, 100.22, -0.34),
        l7=LARGEST(
            datetime.datetime(2025, 1, 1),
            datetime.datetime(2024, 1, 1),
            datetime.datetime(2023, 1, 1),
        ),
        l8=LARGEST("", "alphabet soup", "Hello World"),
        l9=LARGEST(None, "alphabet soup", "Hello World"),
    )


def avg_acctbal_wo_debt():
    # For each region, what is the average account balance of all
    # customers in a hypothetical scenario where all debt was erased
    return regions.CALCULATE(
        region_name=name,
        avg_bal_without_debt_erasure=AVG(LARGEST(nations.customers.account_balance, 0)),
    )


def odate_and_rdate_avggap():
    # Average gap, in days, for shipments between when they were ordered
    # versus when they were expected to arrive (or when they actually arrived,
    # if they were early), for shipments done via rail
    delay_info = lines.WHERE(HAS(order) & (ship_mode == "RAIL")).CALCULATE(
        day_gap=DATEDIFF("days", order.order_date, SMALLEST(commit_date, receipt_date))
    )
    return TPCH.CALCULATE(avg_gap=AVG(delay_info.day_gap))


def simple_var_std():
    return nations.WHERE(ISIN(name, ("ALGERIA", "ARGENTINA"))).CALCULATE(
        name,
        var=VAR(suppliers.account_balance),
        std=STD(suppliers.account_balance),
        sample_var=VAR(suppliers.account_balance, type="sample"),
        sample_std=STD(suppliers.account_balance, type="sample"),
        pop_var=VAR(suppliers.account_balance, type="population"),
        pop_std=STD(suppliers.account_balance, type="population"),
    )


def simple_var_std_with_nulls():
    first_customers = customers.WHERE(ISIN(key, (1, 2, 3))).CALCULATE(
        key_0=KEEP_IF(account_balance, key > 3),
        key_1=KEEP_IF(account_balance, key > 2),
        key_2=KEEP_IF(account_balance, key > 1),
    )
    return TPCH.CALCULATE(
        var_samp_0_nnull=VAR(first_customers.key_0, type="sample"),
        var_samp_1_nnull=VAR(first_customers.key_1, type="sample"),
        var_samp_2_nnull=VAR(first_customers.key_2, type="sample"),
        var_pop_0_nnull=VAR(first_customers.key_0),
        var_pop_1_nnull=VAR(first_customers.key_1),
        var_pop_2_nnull=VAR(first_customers.key_2),
        std_samp_0_nnull=STD(first_customers.key_0, type="sample"),
        std_samp_1_nnull=STD(first_customers.key_1, type="sample"),
        std_samp_2_nnull=STD(first_customers.key_2, type="sample"),
        std_pop_0_nnull=STD(first_customers.key_0),
        std_pop_1_nnull=STD(first_customers.key_1),
        std_pop_2_nnull=STD(first_customers.key_2),
    )


def deep_best_analysis():
    richest_nation_cust = customers.BEST(
        by=(account_balance.DESC(), key.ASC()), per="nations"
    )
    richest_region_cust = customers.BEST(
        by=(account_balance.DESC(), key.ASC()), per="regions"
    )
    most_avail_region_supply = supply_records.BEST(
        by=(available_quantity.DESC(), part_key.ASC()), per="regions"
    )
    best_region_supplier = (
        suppliers.WHERE(HAS(most_avail_region_supply))
        .CALCULATE(
            p_key=most_avail_region_supply.part_key,
            p_qty=most_avail_region_supply.available_quantity,
        )
        .BEST(by=(p_qty.DESC(), key.ASC()), per="regions")
    )
    return (
        regions.CALCULATE(r_name=name)
        .nations.WHERE(HAS(richest_nation_cust))
        .CALCULATE(
            r_name=r_name,
            n_name=name,
            c_key=richest_nation_cust.key,
            c_bal=richest_nation_cust.account_balance,
            cr_bal=richest_region_cust.account_balance,
            s_key=best_region_supplier.key,
            p_key=best_region_supplier.p_key,
            p_qty=best_region_supplier.p_qty,
            cg_key=customers.BEST(by=(account_balance.DESC(), key.ASC())).key,
        )
        .TOP_K(10, by=n_name.ASC())
    )


def simple_cross_1():
    # Every combination of region names
    return (
        regions.CALCULATE(r1=name)
        .CROSS(regions)
        .CALCULATE(r1, r2=name)
        .ORDER_BY(r1.ASC(), r2.ASC())
    )


def simple_cross_2():
    # Every combination of region names, excluding cases where
    # the two regions are the same
    return (
        regions.CALCULATE(r1=name)
        .CROSS(regions)
        .CALCULATE(r1, r2=name)
        .WHERE(r1 != r2)
        .ORDER_BY(r1.ASC(), r2.ASC())
    )


def simple_cross_3():
    # Same as simple_cross_8, but for every combination of nation1 in ASIA
    # and nation2 in AMERICA in April-1992, only consider orders shipped
    # by "SHIP" mode, only considering customers in debt.
    nation_combinations = (
        regions.WHERE(name == "ASIA")
        .nations.CALCULATE(s_key=key, supplier_nation=name)
        .CROSS(regions.WHERE(name == "AMERICA").nations.CALCULATE(customer_nation=name))
    )
    selected_purchases = (
        customers.WHERE(account_balance < 0)
        .orders.WHERE((YEAR(order_date) == 1992) & (MONTH(order_date) == 4))
        .lines.WHERE((supplier.nation_key == s_key) & (ship_mode == "SHIP"))
    )
    return nation_combinations.CALCULATE(
        supplier_nation,
        customer_nation,
        nation_combinations=COUNT(selected_purchases),
    ).WHERE(HAS(selected_purchases))


def simple_cross_4():
    # For each region, count how many OTHER regions
    # have the same first letter as the region
    other_regions = CROSS(regions).WHERE(
        (name != region_name) & (name[:1] == region_name[:1])
    )
    return (
        regions.CALCULATE(region_name=name)
        .CALCULATE(region_name, n_other_regions=COUNT(other_regions))
        .ORDER_BY(region_name.ASC())
    )


def simple_cross_5():
    # For every combination of part size & order priority, which order priority
    # had the highest quantity of parts of that size shipped in January 1998
    # without tax or discount and via ship? Only consider the 10 smallest part
    # sizes, and large parts.
    sizes = (
        parts.WHERE(STARTSWITH(container, "LG"))
        .PARTITION(name="sizes", by=size)
        .CALCULATE(part_size=size)
        .TOP_K(10, by=size.ASC())
    )
    order_info = (
        orders.CALCULATE(order_priority)
        .WHERE((YEAR(order_date) == 1998) & (MONTH(order_date) == 1))
        .lines.WHERE(
            (part.size == part_size)
            & (tax == 0)
            & (discount == 0)
            & (ship_mode == "SHIP")
            & STARTSWITH(part.container, "LG")
        )
    )
    best_priority = (
        CROSS(order_info.PARTITION(name="priorities", by=order_priority))
        .CALCULATE(total_qty=KEEP_IF(SUM(lines.quantity), SUM(lines.quantity) > 0))
        .BEST(by=total_qty.DESC(), per="sizes")
    )
    return sizes.CALCULATE(
        part_size,
        best_order_priority=best_priority.order_priority,
        best_order_priority_qty=best_priority.total_qty,
    )


def simple_cross_6():
    # Count how many combinations of 2 DISTINCT customers exist that were from the
    # same nation, same market segment, only considering customers with an account balance
    # over 9990, where the first customer has a lower key than the second customer
    predicates = account_balance > 9990
    original_customers = customers.CALCULATE(
        original_customer_key=key,
        original_customer_nation_key=nation_key,
        original_customer_segment=market_segment,
    ).WHERE(predicates)
    other_customers_by_same_customer_balance = original_customers.CROSS(
        customers.WHERE(predicates)
    ).WHERE(
        (nation_key == original_customer_nation_key)
        & (key > original_customer_key)
        & (market_segment == original_customer_segment)
    )
    return TPCH.CALCULATE(n_pairs=COUNT(other_customers_by_same_customer_balance))


def simple_cross_7():
    # For every part from Manufacturer#3 of Brand#35
    # with "tomato" in the name, count how many OTHER parts
    # from the same manufacturer & brand with "tomato" in the name
    # have difference of 5 dolars in its retail price, considering only the f
    # irst 5 parts with the highest number of other parts, breaking ties by part key
    original_parts = parts.WHERE(
        (manufacturer == "Manufacturer#3")
        & (brand == "Brand#35")
        & (CONTAINS(name, "tomato"))
    ).CALCULATE(
        original_part_key=key,
        original_manufacturer=manufacturer,
        original_brand=brand,
        original_price=retail_price,
    )
    return original_parts.CALCULATE(
        original_part_key,
        n_other_parts=COUNT(
            CROSS(
                parts.WHERE(
                    (manufacturer == original_manufacturer)
                    & (brand == original_brand)
                    & (CONTAINS(name, "tomato"))
                    & (key > original_part_key)
                    & (ABS(retail_price - original_price) < 5.0)
                )
            )
        ),
    ).TOP_K(5, by=[n_other_parts.DESC(), original_part_key.ASC()])


def simple_cross_8():
    # For every unique combination of region1 & region2, count how many
    # lineitems shipped in March-1998 and clerk #7
    # were from a supplier in debt in region1 by a customer in region2 in the
    # automobile market segment.
    selected_lineitems = (
        nations.customers.WHERE(market_segment == "AUTOMOBILE")
        .orders.WHERE(clerk == "Clerk#000000007")
        .lines.WHERE(
            (YEAR(ship_date) == 1998)
            & (MONTH(ship_date) == 3)
            & (
                supplier.WHERE(account_balance < 0).nation.region.name
                == supplier_region
            )
        )
    )
    region_combinations = regions.CALCULATE(supplier_region=name).CROSS(
        regions.CALCULATE(customer_region=name)
    )
    return region_combinations.WHERE(HAS(selected_lineitems)).CALCULATE(
        supplier_region, customer_region, region_combinations=COUNT(selected_lineitems)
    )


def simple_cross_9():
    # Every combination of different nations from the same region
    return (
        regions.CALCULATE(r1=name)
        .nations.CALCULATE(n1=name)
        .CROSS(regions.CALCULATE(r2=name).nations)
        .CALCULATE(n1, n2=name)
        .WHERE((r1 == r2) & (n1 != n2))
        .ORDER_BY(n1.ASC(), n2.ASC())
        .TOP_K(10, by=[n1.ASC(), n2.ASC()])
    )


def simple_cross_10():
    # For each region, count how many nations in OTHER regions
    # have the same first letter as the region
    other_regions = CROSS(regions.CALCULATE(r2=name).nations).WHERE(
        (r2 != region_name) & (name[:1] == region_name[:1])
    )
    return (
        regions.CALCULATE(region_name=name)
        .CALCULATE(region_name, n_other_nations=COUNT(other_regions))
        .ORDER_BY(region_name.ASC())
    )


def simple_cross_11():
    # Count how many orders were made on the first date that the orders
    # were made (using CROSS to derive global values)
    global_info = TPCH.CALCULATE(min_date=MIN(orders.order_date))
    selected_orders = orders.WHERE(order_date == CROSS(global_info).SINGULAR().min_date)
    return TPCH.CALCULATE(n=COUNT(selected_orders))


def simple_cross_12():
    # List every combination of order priority and market segment,
    # alphabetized.
    priorities = orders.PARTITION(name="priorities", by=order_priority).CALCULATE(
        order_priority
    )
    segments = customers.PARTITION(name="segments", by=market_segment)
    return (
        priorities.CROSS(segments)
        .CALCULATE(order_priority, market_segment)
        .ORDER_BY(order_priority.ASC(), market_segment.ASC())
    )


def simple_cross_13():
    # Silly case of crossing 2+ global contexts to get shared variables
    return (
        TPCH.CALCULATE(a="foo")
        .CROSS(TPCH.CALCULATE(b="bar").CROSS(TPCH.CALCULATE(c="fizz")))
        .CROSS(
            (TPCH.CALCULATE(d="buzz").CROSS(TPCH.CALCULATE(e="foobar"))).CROSS(
                TPCH.CALCULATE(f="fizzbuzz").CROSS(TPCH.CALCULATE(g="yay"))
            )
        )
        .CALCULATE(a, b, c, d, e, f, g)
    )


def simple_cross_14():
    # Using cross to introduce global variables instead of referencing an
    # ancestor context. In this case, for each region accesses the name, a
    # string 'foo', and counts how many nations in that region start with
    # either A, B, or C.
    global_vars = CROSS(TPCH.CALCULATE(x="foo", letters=["A", "B", "C"])).SINGULAR()
    return regions.CALCULATE(
        region_name=name,
        x=global_vars.x,
        n=COUNT(nations.WHERE(ISIN(name[:1], global_vars.letters))),
    ).ORDER_BY(region_name.ASC())


def simple_cross_15():
    # Crossing 2+ partition clauses to get all distinct combinations of the
    # grouping keys, which in this case are just a binary variable. Each clause
    # is the regions grouped on whether the name of the region contains a
    # specified letter, and the key is that latter (if present) or '_' (if not).
    ra = (
        regions.CALCULATE(a=IFF(CONTAINS(name, "A"), "A", "*"))
        .PARTITION(name="a_groups", by=a)
        .CALCULATE(a)
    )
    re = (
        regions.CALCULATE(e=IFF(CONTAINS(name, "E"), "E", "*"))
        .PARTITION(name="e_groups", by=e)
        .CALCULATE(e)
    )
    ri = (
        regions.CALCULATE(i=IFF(CONTAINS(name, "I"), "I", "*"))
        .PARTITION(name="i_groups", by=i)
        .CALCULATE(i)
    )
    ro = (
        regions.CALCULATE(o=IFF(CONTAINS(name, "O"), "O", "*"))
        .PARTITION(name="o_groups", by=o)
        .CALCULATE(o)
    )
    return (ra.CROSS(re)).CROSS(ri.CROSS(ro)).CALCULATE(a, e, i, o).ORDER_BY(a, e, i, o)


def simple_cross_16():
    # Strange way to count how many customers have the an account balance
    # within 10 of the global minimum, and how many suppliers have an account
    # balance within 10 of the global maximum.
    glob1 = TPCH.CALCULATE(min_balance=MIN(customers.account_balance))
    cust = customers.WHERE(account_balance <= (CROSS(glob1).min_balance + 10.0))
    glob2 = TPCH.CALCULATE(max_balance=MAX(suppliers.account_balance))
    supp = suppliers.WHERE(account_balance >= (CROSS(glob2).max_balance - 10.0))
    return TPCH.CALCULATE(n1=COUNT(cust), n2=COUNT(supp))


def quantile_function_test_1():
    selected_orders = customers.orders.WHERE(YEAR(order_date) == 1998)
    return TPCH.CALCULATE(
        seventieth_order_price=QUANTILE(selected_orders.total_price, 0.7)
    )


def quantile_function_test_2():
    selected_orders = customers.orders.WHERE(YEAR(order_date) == 1998)
    return nations.TOP_K(5, by=name.ASC()).CALCULATE(
        region_name=region.name,
        nation_name=name,
        orders_min=QUANTILE(selected_orders.total_price, 0.0),
        orders_1_percent=QUANTILE(selected_orders.total_price, 0.01),
        orders_10_percent=QUANTILE(selected_orders.total_price, 0.1),
        orders_25_percent=QUANTILE(selected_orders.total_price, 0.25),
        orders_median=QUANTILE(selected_orders.total_price, 0.5),
        orders_75_percent=QUANTILE(selected_orders.total_price, 0.75),
        orders_90_percent=QUANTILE(selected_orders.total_price, 0.90),
        orders_99_percent=QUANTILE(selected_orders.total_price, 0.99),
        orders_max=QUANTILE(selected_orders.total_price, 1.0),
    )


def quantile_function_test_3():
    selected_orders = customers.orders.WHERE(YEAR(order_date) == 1998).CALCULATE(
        value=KEEP_IF(total_price, order_priority == "1-URGENT")
    )
    return nations.TOP_K(5, by=name.ASC()).CALCULATE(
        region_name=region.name,
        nation_name=name,
        orders_min=QUANTILE(selected_orders.total_price, 0.0),
        orders_1_percent=QUANTILE(selected_orders.total_price, 0.01),
        orders_10_percent=QUANTILE(selected_orders.total_price, 0.1),
        orders_25_percent=QUANTILE(selected_orders.total_price, 0.25),
        orders_median=QUANTILE(selected_orders.total_price, 0.5),
        orders_75_percent=QUANTILE(selected_orders.total_price, 0.75),
        orders_90_percent=QUANTILE(selected_orders.total_price, 0.90),
        orders_99_percent=QUANTILE(selected_orders.total_price, 0.99),
        orders_max=QUANTILE(selected_orders.total_price, 1.0),
    )


def quantile_function_test_4():
    selected_orders = customers.orders.WHERE(clerk == "Clerk#000000272").CALCULATE(
        value=KEEP_IF(total_price, order_priority == "1-URGENT")
    )
    return nations.TOP_K(5, by=name.ASC()).CALCULATE(
        region_name=region.name,
        nation_name=name,
        orders_min=QUANTILE(selected_orders.total_price, 0.0),
        orders_1_percent=QUANTILE(selected_orders.total_price, 0.01),
        orders_10_percent=QUANTILE(selected_orders.total_price, 0.1),
        orders_25_percent=QUANTILE(selected_orders.total_price, 0.25),
        orders_median=QUANTILE(selected_orders.total_price, 0.5),
        orders_75_percent=QUANTILE(selected_orders.total_price, 0.75),
        orders_90_percent=QUANTILE(selected_orders.total_price, 0.90),
        orders_99_percent=QUANTILE(selected_orders.total_price, 0.99),
        orders_max=QUANTILE(selected_orders.total_price, 1.0),
    )


def double_cross():
    # For each of the first 10 weeks of orders, identify the ratio between the
    # cumulative number of lines returned via train versus the cumulative numbe
    # of urgent orders with status F. Also return the numbers of orders/lines in
    # each week.
    global_info = TPCH.CALCULATE(min_date=MIN(orders.order_date))
    order_week_info = (
        global_info.orders.CALCULATE(ord_wk=DATEDIFF("week", min_date, order_date))
        .WHERE((ord_wk < 10) & (order_status == "F") & (order_priority == "1-URGENT"))
        .PARTITION(name="weeks", by=ord_wk)
        .CALCULATE(ord_wk, n_orders=COUNT(orders))
    )
    line_week_info = (
        global_info.lines.CALCULATE(line_wk=DATEDIFF("week", min_date, receipt_date))
        .WHERE(
            (line_wk < 10)
            & (return_flag == "R")
            & (YEAR(receipt_date) == 1992)
            & (ship_mode == "RAIL")
        )
        .PARTITION(name="weeks", by=line_wk)
        .CALCULATE(line_wk, n_lines=COUNT(lines))
    )
    return (
        order_week_info.CROSS(line_week_info)
        .WHERE(ord_wk == line_wk)
        .CALCULATE(
            wk=ord_wk,
            n_lines=n_lines,
            n_orders=n_orders,
            lpo=ROUND(
                RELSUM(n_lines, by=line_wk.ASC(), cumulative=True)
                / RELSUM(n_orders, by=ord_wk.ASC(), cumulative=True),
                4,
            ),
        )
        .ORDER_BY(wk.ASC())
    )


def pagerank(n_iters):
    """
    Computes the PageRank computation on the PAGERANK graph, starting with the
    base page_rank values with an even distribution of 1.0 / n, where n is the
    number of sites in the graph, then iteratively updates the page_rank values
    based on the outgoing links and the damping factor d. Repeats the process
    for n_iters iterations, returning the final page_rank values for each site,
    rounded to 5 decimal places. Makes the following assumptions:

    - If a site has no outgoing links, then it has a single entry in
      `outgoing_links` where `target_key` is null.
    - If there is a site with no incoming links, and there are no sites w/o
      any outgoing links, the site w/o the incoming link has a dummy link where
      the source & target key are the same, which should be ignored in the
      PageRank calculation.
    """

    # The dampening factor
    d = 0.85

    # The expression used to determine the number of sites the graph links to,
    # accounting for sites without links (which implicitly link to everything)
    # and sites with a dummy link to themselves (which should be ignored).
    n_out_expr = SUM(
        outgoing_links.CALCULATE(
            n_target=IFF(ABSENT(target_key), n, INTEGER((source_key != target_key)))
        ).n_target
    )

    # The seed value for the PageRank computation, which is evenly distributed.
    # Also computes the number of sites in the graph & the number of sites each
    # site links to, which are both used downstream.
    source = sites.CALCULATE(n=RELSIZE()).CALCULATE(page_rank=1.0 / n)

    if n_iters > 0:
        source = source.CALCULATE(n_out=n_out_expr, damp_modifier=0.15 / n)

    # Repeats the following procedure for n_iters iterations to build the next
    # generation of PageRank values from the current generation.
    for i in range(n_iters):
        # For each site, find all sites that it links to and accumulate the
        # PageRank values from the current site (divided by the # of links) in
        # those linked sites, while also considering the damping factor. Uses
        # RELSUM after partitioning on the destination site to perform the
        # accumulation, then filters to only keep the one row of the
        # destination site that came from the self-link. This ensures that each
        # site is included once after each iteration, and the `n_out` value for
        # that site is daisy-chained to the next iteration.
        source = (
            source.outgoing_links.CALCULATE(
                dummy_link=PRESENT(target_key) & (source_key == target_key),
                consider_link=INTEGER(ABSENT(target_key) | (source_key != target_key)),
            )
            .target_site.PARTITION(name=f"s{i}", by=key)
            .target_site.CALCULATE(
                damp_modifier,
                n_out,
                page_rank=damp_modifier
                + d * RELSUM(consider_link * page_rank / n_out, per=f"s{i}"),
            )
            .WHERE(dummy_link)
        )

    # Output the final PageRank values, rounded to 5 decimal places,
    return source.CALCULATE(key, page_rank=ROUND(page_rank, 5)).ORDER_BY(key.ASC())


def agg_simplification_1():
    # Partition the tickers on the value
    # `LENGTH(KEEP_IF(exchange, exchange != "NYSE Arca"))`, then for every
    # combination of 1, 2, -1, -3, 0, 0.5, null, and the partition key, call
    # the aggregation functions SUM, COUNT, NDISTINCT, AVG, MIN, MAX,
    # ANYTHING, and MEDIAN, and QUANTILE on each of the inputs.
    kwargs = {}
    args = [
        tickers.one,
        tickers.two,
        tickers.negative_one,
        tickers.negative_three,
        tickers.zero,
        tickers.half,
        tickers.null,
        tickers.aug_exchange,
    ]
    functions = [
        ("su", SUM),
        ("co", COUNT),
        ("nd", NDISTINCT),
        ("av", AVG),
        ("mi", MIN),
        ("ma", MAX),
        ("an", ANYTHING),
        ("me", MEDIAN),
    ]
    for prefix, func in functions:
        for idx, arg in enumerate(args):
            kwargs[f"{prefix}{idx + 1}"] = func(arg)
    for idx, arg in enumerate(args):
        kwargs[f"qu{idx + 1}"] = QUANTILE(arg, (idx + 1) / 10)
    return (
        tickers.CALCULATE(
            aug_exchange=LENGTH(KEEP_IF(exchange, exchange != "NYSE Arca"))
        )
        .CALCULATE(
            one=1,
            two=2,
            negative_one=-1,
            negative_three=-3,
            zero=0,
            half=0.5,
            null=None,
        )
        .PARTITION(name="exchanges", by=aug_exchange)
        .CALCULATE(
            aug_exchange,
            **kwargs,
        )
        .ORDER_BY(aug_exchange.ASC())
    )


def agg_simplification_2():
    # Partition the customers by city/state then by state to compute the
    # following aggregations per-state:
    # 1. Number of cities pers state
    # 2. Total number of customers per state
    # 3. Total postal code sum per state
    # 4. Total number of customers with names starting with "j" per state
    # 5. Minimum phone number per state
    # 6. Maximum phone number per state
    # 7-9: Convoluted ways to pass around the lowercase state name
    return (
        customers.PARTITION(name="cities", by=(city, state))
        .CALCULATE(
            n=COUNT(customers),
            nj=COUNT(KEEP_IF(customers.name, STARTSWITH(LOWER(customers.name), "j"))),
            sz=SUM(INTEGER(customers.postal_code)),
            minp=MIN(customers.phone),
            maxp=MAX(customers.phone),
            anys=ANYTHING(LOWER(customers.state)),
        )
        .PARTITION(name="states", by=state)
        .CALCULATE(
            state,
            a1=COUNT(cities),
            a2=SUM(cities.n),
            a3=SUM(cities.nj),
            a4=SUM(cities.sz),
            a5=MIN(cities.minp),
            a6=MAX(cities.maxp),
            a7=MIN(cities.anys),
            a8=MAX(cities.anys),
            a9=ANYTHING(cities.anys),
        )
        .ORDER_BY(state.ASC())
    )


def simple_division_by_zero():
    return lines.TOP_K(1, by=discount.ASC()).CALCULATE(
        computed_value=extended_price / discount
    )


def division_with_multiple_ops():
    """Test: a*(c / b) + z pattern"""
    return lines.TOP_K(1, by=(discount.ASC(), tax.ASC())).CALCULATE(
        computed_value=quantity * (extended_price / discount) + tax
    )


def division_with_complex_operands():
    """Test: (a+b)/(z*2) pattern"""
    return lines.TOP_K(1, by=discount.ASC()).CALCULATE(
        computed_value=(extended_price + tax) / (discount * 2)
    )


def division_with_keep_if_denom():
    """Test: x / KEEP_IF(y, y > threshold) - denominator already has KEEP_IF"""
    return lines.TOP_K(1, by=discount.ASC()).CALCULATE(
        computed_value=extended_price / KEEP_IF(discount, discount > 0.05)
    )


def division_with_iff_denom_true_branch():
    """Test: x / IFF(cond, y, fallback) - division by IFF where divisor is in true branch"""
    return lines.TOP_K(1, by=discount.ASC()).CALCULATE(
        computed_value=extended_price / IFF(discount > 0, discount, 1)
    )


def division_with_iff_denom_false_branch():
    """Test: x / IFF(cond, fallback, y) - division by IFF where divisor is in false branch"""
    return lines.TOP_K(1, by=discount.ASC()).CALCULATE(
        computed_value=extended_price / IFF(discount > 0, 1, discount)
    )


def iff_with_aggregates_on_different_collections():
    """
    Test for issue #560: an IFF whose branches are
    aggregates over two different collections used to raise
    `KeyError: 'agg_1'` during SQL generation when only one of the
    two branches ended up referenced in the final output.
    """
    return TPCH.CALCULATE(res_is_nothing=0).CALCULATE(
        output=IFF(res_is_nothing == 1, COUNT(customers), COUNT(suppliers))
    )


def cross_similar_partitions():
    """
    Test for issue #561: CROSS between two PARTITION results that
    both expose a term named "year" (each PARTITION's own key) used to
    raise an AssertionError deep in relational conversion.
    It now raises a clear PyDoughQDAGException at qualification time instead,
    since "year" is ambiguous between the two crossed collections
    (matching how this same ambiguity is already handled elsewhere in PyDough)
    """

    a = (
        orders.CALCULATE(year=YEAR(order_date))
        .PARTITION(name="a_years", by=year)
        .CALCULATE(year=year, total_a=SUM(orders.total_price))
    )
    b = (
        orders.CALCULATE(year=YEAR(order_date))
        .PARTITION(name="b_years", by=year)
        .CALCULATE(other_year=year, total_b=COUNT(orders))
    )
    return a.CROSS(b).WHERE(year == other_year).CALCULATE(year, total_a, total_b)


def partition_self_reference():
    """
    Test fix for the crash that happens when a PARTITION variable is referenced
    inside its own CALCULATE.
    """
    c1 = customers.PARTITION(name="by_marketsegment", by=market_segment)
    return c1.CALCULATE(x=COUNT(c1))


def partition_by_literal():
    """
    Test that passing a bare Python literal as PARTITION's
    `by=` argument is now giving a descriptive error message instead of
    crashing with an unhandled `TypeError: 'int' object is not iterable`.
    """
    return (
        customers.WHERE(account_balance > 0)
        .PARTITION(name="all_group", by=1)
        .CALCULATE(total=COUNT(customers))
    )


def partition_by_child_reference():
    """
    Test that passing a term from a child collection
    (not a direct property of the collection being partitioned)
    as PARTITION's `by=` argument is now giving a descriptive error message
    instead of silently qualifying and producing an incorrect result.
    """
    return orders.PARTITION(name="by_cust_key", by=customer.key).CALCULATE(
        total=COUNT(orders)
    )


def partition_same_keys_different_filter():
    """
    Test that two PARTITION calls using the same grouping keys
    but different WHERE filters on their input collection are not treated as
    equal.
    """
    by_status_1995 = (
        orders.WHERE(YEAR(order_date) == 1995)
        .PARTITION(name="g1995", by=order_status)
        .CALCULATE(v=SUM(orders.total_price))
    )
    by_status_1996 = (
        orders.WHERE(YEAR(order_date) == 1996)
        .PARTITION(name="g1996", by=order_status)
        .CALCULATE(v=SUM(orders.total_price))
    )
    return TPCH.CALCULATE(
        total_1995=SUM(by_status_1995.v),
        total_1996=SUM(by_status_1996.v),
    )


def partition_same_keys_different_filter_shared_name():
    """
    Variation of `partition_same_keys_different_filter`: same
    two differently-filtered PARTITION calls, but this time both are given
    the same `name=`. This must produce the exact same (correct, independent)
    results as the differently-named version.
    """
    by_status_1995 = (
        orders.WHERE(YEAR(order_date) == 1995)
        .PARTITION(name="g", by=order_status)
        .CALCULATE(v=SUM(orders.total_price))
    )
    by_status_1996 = (
        orders.WHERE(YEAR(order_date) == 1996)
        .PARTITION(name="g", by=order_status)
        .CALCULATE(v=SUM(orders.total_price))
    )
    return TPCH.CALCULATE(
        total_1995=SUM(by_status_1995.v),
        total_1996=SUM(by_status_1996.v),
    )


def partition_filter_1995_only():
    """
    Variation of `partition_same_keys_different_filter`:
    evaluates just the 1995-filtered partition on its own, so its result can
    be checked against the matching column of the combined query.
    """
    by_status_1995 = (
        orders.WHERE(YEAR(order_date) == 1995)
        .PARTITION(name="g1995", by=order_status)
        .CALCULATE(v=SUM(orders.total_price))
    )
    return TPCH.CALCULATE(total_1995=SUM(by_status_1995.v))


def partition_filter_1996_only():
    """
    Same as partition_filter_1995_only but
    evaluates just the 1996-filtered partition.
    """
    by_status_1996 = (
        orders.WHERE(YEAR(order_date) == 1996)
        .PARTITION(name="g1996", by=order_status)
        .CALCULATE(v=SUM(orders.total_price))
    )
    return TPCH.CALCULATE(total_1996=SUM(by_status_1996.v))


def partition_same_keys_same_filter():
    """
    Variation of `partition_same_keys_different_filter`: two
    PARTITION calls with identical grouping keys AND identical WHERE
    filters are genuinely equivalent, so the fix must not
    prevent them from still being recognized as equal (collapsed into a
    single subquery instead of being computed twice).
    """
    by_status_a = (
        orders.WHERE(YEAR(order_date) == 1995)
        .PARTITION(name="ga", by=order_status)
        .CALCULATE(v=SUM(orders.total_price))
    )
    by_status_b = (
        orders.WHERE(YEAR(order_date) == 1995)
        .PARTITION(name="gb", by=order_status)
        .CALCULATE(v=SUM(orders.total_price))
    )
    return TPCH.CALCULATE(
        total_a=SUM(by_status_a.v),
        total_b=SUM(by_status_b.v),
    )


def partition_same_keys_different_filter_distinct_aggs():
    """
    Variation of `partition_same_keys_different_filter` using different
    aggregations at each level (AVG within each partition, then MIN/MAX
    across partitions) instead of SUM at both levels, so the aggregations
    themselves cannot mask a dedup bug.
    """
    by_status_1995 = (
        orders.WHERE(YEAR(order_date) == 1995)
        .PARTITION(name="g1995", by=order_status)
        .CALCULATE(v=AVG(orders.total_price))
    )
    by_status_1996 = (
        orders.WHERE(YEAR(order_date) == 1996)
        .PARTITION(name="g1996", by=order_status)
        .CALCULATE(v=AVG(orders.total_price))
    )
    return TPCH.CALCULATE(
        min_1995=MIN(by_status_1995.v),
        max_1995=MAX(by_status_1995.v),
        min_1996=MIN(by_status_1996.v),
        max_1996=MAX(by_status_1996.v),
    )


def partition_four_colors_same_keys():
    """
    Four identical PARTITION calls group parts by brand,
    with filters on whether the name contains different color
    (smoke, rose, turquoise, spring). Count the number of matching parts per
    brand, then globally calculate the maximum number of such parts
    """
    smoke = (
        parts.WHERE(CONTAINS(name, "smoke"))
        .PARTITION(name="p", by=brand)
        .CALCULATE(n=COUNT(parts))
    )
    rose = (
        parts.WHERE(CONTAINS(name, "rose"))
        .PARTITION(name="p", by=brand)
        .CALCULATE(n=COUNT(parts))
    )
    turquoise = (
        parts.WHERE(CONTAINS(name, "turquoise"))
        .PARTITION(name="p", by=brand)
        .CALCULATE(n=COUNT(parts))
    )
    spring = (
        parts.WHERE(CONTAINS(name, "spring"))
        .PARTITION(name="p", by=brand)
        .CALCULATE(n=COUNT(parts))
    )
    return TPCH.CALCULATE(
        max_smoke=MAX(smoke.n),
        max_rose=MAX(rose.n),
        max_turquoise=MAX(turquoise.n),
        max_spring=MAX(spring.n),
    )


def partition_subset_filter():
    """
    Variation of `partition_same_keys_different_filter` where one
    partition's filter is a strict subset of the other's (a conjunction
    that includes the first filter as one of its conditions), rather than a
    fully different filter, to check that the two are still correctly
    distinguished.
    """
    by_status_1995 = (
        orders.WHERE(YEAR(order_date) == 1995)
        .PARTITION(name="g1995", by=order_status)
        .CALCULATE(v=SUM(orders.total_price))
    )
    by_status_1995_urgent = (
        orders.WHERE((YEAR(order_date) == 1995) & (order_priority == "1-URGENT"))
        .PARTITION(name="g1995_urgent", by=order_status)
        .CALCULATE(v=SUM(orders.total_price))
    )
    return TPCH.CALCULATE(
        total_1995=SUM(by_status_1995.v),
        total_1995_urgent=SUM(by_status_1995_urgent.v),
    )


def partition_same_filter_different_order():
    """
    Variation of `partition_same_keys_same_filter` where the two partitions
    use filters that are semantically identical but written with the
    equality operands in a different order (`YEAR(order_date) == 1995` vs
    `1995 == YEAR(order_date)`), to check that these are still correctly
    recognized as producing the same (correct) result.
    """
    by_status_a = (
        orders.WHERE(YEAR(order_date) == 1995)
        .PARTITION(name="ga", by=order_status)
        .CALCULATE(v=SUM(orders.total_price))
    )
    by_status_b = (
        orders.WHERE(1995 == YEAR(order_date))
        .PARTITION(name="gb", by=order_status)
        .CALCULATE(v=SUM(orders.total_price))
    )
    return TPCH.CALCULATE(
        total_a=SUM(by_status_a.v),
        total_b=SUM(by_status_b.v),
    )


def join_strings_too_few_values():
    """
    Test that calling JOIN_STRINGS with a delimiter and fewer than two
    values to join is now giving a descriptive error message.
    """
    return orders.CALCULATE(cust_ids=JOIN_STRINGS(", ", customer.key))


def isin_non_literal_arg():
    """
    Test that passing a PyDough expression
    (not a tuple/list of literals) to ISIN's second argument is giving
    a descriptive error message instead of crashing with an unhandled
    `AssertionError` during SQL generation.
    """
    return orders.WHERE(ISIN(customer_key, (customer.key)))


def isin_mixed_literal_list():
    """
    Test that passing a tuple mixing literals with a PyDough expression
    as ISIN's second argument is giving a descriptive error message
    instead of crashing with an unhandled `AssertionError` while coercing
    the argument.
    """
    return orders.WHERE(ISIN(customer_key, (1, customer.key, 3)))


def replace_non_string_arg():
    """
    Test that calling REPLACE with a non-string first argument (e.g. an
    integer column) generates valid SQL for dialects like Postgres that
    require an explicit cast to text, instead of generating SQL that fails
    at runtime with a type mismatch.
    """
    return (
        customers.WHERE(key <= 5)
        .CALCULATE(clean_key=REPLACE(key, "1", "one"))
        .ORDER_BY(key.ASC())
    )


def partition_key_name_collision():
    """
    Test for fixing the problem with shadowing a collection's own column
    with a same-named CALCULATE term
    (`orders.CALCULATE(key=customer.key, ...)`, and `orders` already has its
    own `key` column), then using that term as a PARTITION key,
    used to cause a `RecursionError`, a `KeyError`, and a silent
    wrong-grouping bug, all from the same name collision.
    """
    invoice_info = orders.CALCULATE(
        order_year=YEAR(order_date),
        key=customer.key,
        order_total=total_price,
    )
    return (
        invoice_info.PARTITION(
            name="customer_groups",
            by=(key),
        )
        .CALCULATE(
            key,
            total=SUM(invoice_info.order_total),
        )
        .WHERE(key <= 3)
    )


def parent_calc_access_error():
    """
    Test that a child collection's CALCULATE cannot reference a term
    defined in a parent collection's CALCULATE, and that doing so raises a
    descriptive error message instead of silently qualifying and producing an
    error later.
    """
    # 'top' calculates 'cust_name' on customers
    top = customers.CALCULATE(cust_name=name)

    # Referencing 'customer.cust_name' from orders causes a lowering error
    result = top.orders.CALCULATE(
        correct_usage=cust_name, incorrect_usage=customer.cust_name
    )
    return result


def shadowed_calc_term():
    """
    The child `customer.CALCULATE(cust_name=phone).orders` redefines `cust_name`
    as `phone`, and `.orders.cust_name` then reads it. Within that child, the nearest
    definition is the inner one, so the value really comes from the child's own
    data.
    """
    return (
        customers.CALCULATE(cust_name=name)
        .orders.CALCULATE(
            key,
            x=MAX(customer.CALCULATE(cust_name=phone).orders.cust_name),
        )
        .TOP_K(5, by=key.ASC())
    )


def partition_child_inherited_term():
    """
    Pair every region with its nations via CROSS, partition the pairs by
    region, and aggregate a term (`region_name`) that was down-streamed from
    the regions CALCULATE *inside the partitioned data*. The PARTITION
    context only exposes `rkey`, so accessing `nations.region_name` through
    the partition child is valid (context_inherits is False).
    """

    return (
        regions.CALCULATE(rkey=key, region_name=name)
        .CROSS(nations)
        .WHERE(region_key == rkey)
        .PARTITION(name="region_groups", by=rkey)
        .CALCULATE(
            rkey,
            region_name=MAX(nations.region_name),
            n_nations=COUNT(nations),
        )
        .ORDER_BY(rkey.ASC())
    )


def partition_filtered_nested_subcollection_count():
    """
    Test for fixing the problem with PARTITION on a filtered collection
    dropping the filter when aggregating over a subcollection nested two
    levels below the partitioned collection (e.g. `orders.lines`), used to
    give a different, incorrect result than aggregating the partitioned
    collection itself (`orders`).
    """
    return (
        orders.CALCULATE(k="x")
        .WHERE(total_price > 100000)
        .PARTITION(name="g", by=k)
        .CALCULATE(
            k,
            n_orders=COUNT(orders),
            n_lines=COUNT(orders.lines),
        )
    )


def nested_decorrelation_cumulative_thresholds():
    """
    Regression test for a stale reverse cardinality bug where nested
    decorrelation (a correlated child of a correlated child) could drop the
    outer grouping keys of an intermediate aggregation, since each level of
    decorrelation must preserve the previous level's grouping guarantees.
    """
    order_info = orders.WHERE(key == 1).CALCULATE(
        order_key=key,
        order_value=SUM(lines.extended_price),
    )
    region_thresholds = regions.WHERE(key <= 2).CALCULATE(r=key)
    region_totals = region_thresholds.CALCULATE(
        r,
        amount=SUM(CROSS(order_info).WHERE(order_key <= r).order_value),
    )
    thresholds = nations.WHERE(key <= 4).CALCULATE(k=key)
    return thresholds.CALCULATE(
        k,
        total_value=SUM(CROSS(region_totals).WHERE(r <= k).amount),
    ).ORDER_BY(k.ASC())


def nested_decorrelation_multiple_aggregates():
    """
    Regression test for the same stale reverse cardinality bug as
    `nested_decorrelation_cumulative_thresholds`, but for a correlated child
    with multiple aggregates, one of which is nested two levels deep
    (`orders.lines.part.lines`).
    """
    line_info = lines.CALCULATE(same_part_count=COUNT(part.lines))
    order_info = orders.WHERE(key == 1).CALCULATE(
        order_key=key,
        order_value=SUM(lines.extended_price),
        part_usage_score=SUM(line_info.same_part_count),
    )
    thresholds = nations.WHERE(key <= 4).CALCULATE(k=key)
    matching_orders = CROSS(order_info).WHERE(order_key <= k)
    return thresholds.CALCULATE(
        k,
        total_value=SUM(matching_orders.order_value),
        part_usage_score=SUM(matching_orders.part_usage_score),
    ).ORDER_BY(k.ASC())


def chained_partition_transformed_key():
    """
    Test for fixing the problem with chaining a second PARTITION on top of a
    PARTITION whose key comes from a CALCULATE that redefines a term using
    its own old value (e.g. `name=LOWER(name)`), used to cause an unhandled
    `KeyError` during relational conversion.
    """
    return (
        nations.CALCULATE(name=LOWER(name))
        .PARTITION(name="a", by=name)
        .PARTITION(name="b", by=name)
        .CALCULATE(name)
        .ORDER_BY(name.ASC())
    )


def group_by_key_repeated_alias():
    """
    Test for fixing the problem with a GROUP BY key being referenced more
    than once in the final SELECT clause (e.g. once as its own term and
    again under a different alias).
    """
    grouped = customers.CALCULATE(nat_key=nation_key).PARTITION(name="g", by=nat_key)
    return grouped.CALCULATE(
        key=nat_key,
        key_again=nat_key,
        cnt=COUNT(customers),
    ).ORDER_BY(key.ASC())


def tablescan_singular():
    """
    A table scan filtered down to a single row, sitting directly under
    the root.
    """
    return regions.WHERE(key == 0)


def tablescan_plural():
    """
    A table scan filtered down to a single row, but `CROSS`-ed onto a
    plural collection, making it reverse-plural.
    """
    return nations.WHERE(key <= 1).CROSS(regions.WHERE(key == 0))


def cross_table_scan_reverse_singular():
    """
    Test for `HybridTree.is_reverse_singular()` wrongly treating
    a table scan as reverse-singular when it is really a cartesian product
    nested below a `CROSS`, which let an aggregation be incorrectly pulled
    above the join and merge separate groups together.
    """
    outer = nations.WHERE(key <= 1).CALCULATE(k=key)
    return (
        outer.CROSS(regions.WHERE(key == 0))
        .CALCULATE(
            k,
            total=ROUND(
                SUM(nations.CALCULATE(n_bal=SUM(customers.account_balance)).n_bal), 2
            ),
        )
        .ORDER_BY(k.ASC())
    )


def window_kwargs_child_reuse():
    """
    Regression test ensuring child collections containing window expressions
    that differ only in keyword arguments (`n`, `default`, `n_buckets`,
    `frame`, `cumulative`) are preserved as separate calculations, while
    identical keyword arguments in different insertion orders still reuse the
    same child collection.
    """
    prev_1 = orders.WHERE(customer_key <= 2).CALCULATE(v=PREV(key, by=key.ASC(), n=1))
    prev_2 = orders.WHERE(customer_key <= 2).CALCULATE(v=PREV(key, by=key.ASC(), n=2))
    prev_default = orders.WHERE(customer_key <= 2).CALCULATE(
        v=PREV(key, by=key.ASC(), n=1, default=100)
    )
    prev_default_reordered = orders.WHERE(customer_key <= 2).CALCULATE(
        v=PREV(key, by=key.ASC(), default=100, n=1)
    )
    pct_2 = orders.WHERE(customer_key <= 2).CALCULATE(
        v=PERCENTILE(by=key.ASC(), n_buckets=2)
    )
    pct_3 = orders.WHERE(customer_key <= 2).CALCULATE(
        v=PERCENTILE(by=key.ASC(), n_buckets=3)
    )
    relsum_prev = orders.WHERE(customer_key <= 2).CALCULATE(
        v=RELSUM(key, by=key.ASC(), frame=(-1, 0))
    )
    relsum_cum = orders.WHERE(customer_key <= 2).CALCULATE(
        v=RELSUM(key, by=key.ASC(), cumulative=True)
    )
    return TPCH.CALCULATE(
        total_prev1=SUM(prev_1.v),
        total_prev2=SUM(prev_2.v),
        total_default100=SUM(prev_default.v),
        total_default100_reordered=SUM(prev_default_reordered.v),
        max_pct2=MAX(pct_2.v),
        max_pct3=MAX(pct_3.v),
        total_relsum_prev=SUM(relsum_prev.v),
        total_relsum_cum=SUM(relsum_cum.v),
    )


def duplicate_window_partition_keys():
    """
    Two partition keys that are aliases of the same column must produce a
    single window `PARTITION BY` key.
    """
    order_info = orders.WHERE(customer_key <= 2).CALCULATE(
        c1=customer_key, c2=customer_key, oid=key
    )
    groups = order_info.PARTITION(name="grp", by=(c1, c2))
    return groups.orders.CALCULATE(
        c1, c2, oid, prev_oid=PREV(oid, by=oid.ASC(), per="grp")
    ).ORDER_BY(c1.ASC(), oid.ASC())


def duplicate_window_order_keys():
    """
    A window sort key given twice must produce a single window `ORDER BY`
    key.
    """
    return (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(
            oid=key,
            c=customer_key,
            prev_oid=PREV(key, by=(key.ASC(), key.ASC())),
        )
        .ORDER_BY(oid.ASC())
    )


def duplicate_window_and_final_keys():
    """
    Repeated window partition keys, window sort keys and final sort keys in
    the same query.
    """
    order_info = orders.WHERE(customer_key <= 2).CALCULATE(
        c1=customer_key, c2=customer_key, oid=key
    )
    groups = order_info.PARTITION(name="grp", by=(c1, c2))
    return groups.orders.CALCULATE(
        c1,
        c2,
        oid,
        running=RELSUM(
            total_price, by=(oid.ASC(), oid.ASC()), per="grp", cumulative=True
        ),
    ).ORDER_BY(c1.ASC(), c2.ASC(), oid.ASC())


def duplicate_orderings_aliases():
    """
    Final sort keys that are aliases of the same column must produce a single
    `ORDER BY` key.
    """
    return (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(oid=key, c1=customer_key, c2=customer_key)
        .ORDER_BY(c1.ASC(), c2.ASC(), oid.ASC())
    )


def duplicate_orderings_join_keys():
    """
    Final sort keys that only become the same column after join key
    substitution must produce a single `ORDER BY` key.
    """
    return (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(oid=key, c1=customer_key, c2=customer.key)
        .ORDER_BY(c1.ASC(), c2.ASC(), oid.ASC())
    )


def duplicate_top_k_orderings():
    """
    A `TOP_K` sort key given twice must produce a single `ORDER BY` key.
    """
    return orders.CALCULATE(oid=key, amount=total_price).TOP_K(
        5, by=(amount.DESC(), amount.DESC(), oid.ASC())
    )


def duplicate_orderings_mixed_direction():
    """
    A later sort key on an expression that is already sorted on is redundant,
    whatever its direction or NULL placement, both in window and final
    orderings.
    """
    return (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(
            oid=key,
            amount=total_price,
            r=RANKING(
                by=(
                    total_price.DESC(),
                    total_price.ASC(),
                    total_price.DESC(na_pos="last"),
                    key.ASC(),
                )
            ),
        )
        .TOP_K(
            5,
            by=(
                amount.DESC(),
                amount.ASC(),
                amount.DESC(na_pos="last"),
                oid.ASC(),
            ),
        )
    )


def duplicate_window_partition_join_keys():
    """
    Window partition keys that only become the same column after join key
    substitution must produce a single `PARTITION BY` key.
    """
    order_info = orders.WHERE(customer_key <= 2).CALCULATE(
        c1=customer_key, c2=customer.key, oid=key
    )
    groups = order_info.PARTITION(name="grp", by=(c1, c2))
    return groups.orders.CALCULATE(
        c1, oid, prev_oid=PREV(oid, by=oid.ASC(), per="grp")
    ).ORDER_BY(c1.ASC(), oid.ASC())


def duplicate_window_keys_in_filter():
    """
    Repeated sort keys in a window function used inside a filter.
    """
    return (
        orders.WHERE(
            RANKING(by=(total_price.DESC(), total_price.DESC(), key.ASC())) <= 3
        )
        .CALCULATE(key, total_price)
        .ORDER_BY(total_price.DESC(), total_price.DESC())
    )


def duplicate_window_keys_best():
    """
    Repeated sort keys in `BEST`, which is translated to a window function.
    """
    return (
        customers.WHERE(key <= 3)
        .CALCULATE(
            key,
            best_order=orders.BEST(
                by=(total_price.DESC(), total_price.DESC(), key.ASC()),
                per="customers",
            ).key,
        )
        .ORDER_BY(key.ASC())
    )


def duplicate_window_partition_multi_level():
    """
    Partition keys taken from two levels of the hierarchy that refer to the
    same column must produce a single `PARTITION BY` key.
    """
    groups = (
        nations.CALCULATE(nk=key)
        .customers.WHERE(account_balance > 9999)
        .CALCULATE(nk2=nation_key)
        .PARTITION(name="grp", by=(nk, nk2))
    )
    return groups.customers.CALCULATE(
        key, nk, rk=RANKING(by=(account_balance.DESC(), key.ASC()), per="grp")
    ).ORDER_BY(key.ASC())


def duplicate_top_k_then_order_by():
    """
    Repeated sort keys in a `TOP_K` that stays below a different
    `ORDER_BY`, which also has repeated sort keys.
    """
    return (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(oid=key, c1=customer_key, c2=customer_key)
        .TOP_K(5, by=(c1.ASC(), c2.ASC(), oid.ASC()))
        .ORDER_BY(oid.DESC(), oid.DESC())
    )


def duplicate_top_k_merged_into_root():
    """
    A `TOP_K` with a repeated sort key followed by an `ORDER_BY` with the same
    keys without the repetition. Once the repetition is removed, the limit is
    merged into the final `ORDER BY` instead of staying in a subquery.
    """
    return (
        orders.WHERE(customer_key <= 2)
        .CALCULATE(oid=key, c1=customer_key, c2=customer_key)
        .TOP_K(5, by=(c1.ASC(), c2.ASC(), oid.ASC()))
        .ORDER_BY(c1.ASC(), oid.ASC())
    )


def aggregate_join_two_sided_key():
    """
    Partitions customers by a calculated key that references both sides of the
    customer-nation join, so the aggregation cannot be split beneath the join.
    """
    return (
        customers.CALCULATE(label=JOIN_STRINGS(" - ", market_segment, nation.name))
        .PARTITION(name="groups", by=label)
        .CALCULATE(
            label,
            n_customers=COUNT(customers),
            total_balance=SUM(customers.account_balance),
        )
        .TOP_K(5, by=label.ASC())
    )


def aggregate_join_nested_two_sided_key():
    """
    Partitions customers by a calculated key that only references the nation
    side of the customer-nation join, but both sides of the nation-region join.
    The aggregation can be split beneath the outer join, but not beneath the
    inner join.
    """
    return (
        customers.CALCULATE(label=JOIN_STRINGS(" - ", nation.name, nation.region.name))
        .PARTITION(name="groups", by=label)
        .CALCULATE(label, n_customers=COUNT(customers))
        .TOP_K(5, by=label.ASC())
    )


def aggregate_join_separate_keys():
    """
    Partitions customers by two keys that each reference only one side of the
    customer-nation join, so the aggregation can still be split beneath it.
    """
    return (
        customers.CALCULATE(nation_name=nation.name)
        .PARTITION(name="groups", by=(market_segment, nation_name))
        .CALCULATE(market_segment, nation_name, n_customers=COUNT(customers))
        .TOP_K(5, by=(market_segment.ASC(), nation_name.ASC()))
    )
