## Key Facts

- **Source collection:** `customers`
- **Limit:** none
- **Data filters:** none

## Query Summary

Pairs every 'customers.orders.PARTITION(name='g1', by=order_status)' row with every 'suppliers.supply_records.PARTITION(name='g2', by=supply_cost)' row, partitioned by order_status.

## Steps

### Step 1 — GlobalContext

Entry point: the graph-level context.


### Step 2 — PartitionBy

Partitions the collection by ['order_status'].

- Keys: `order_status`
- Partition name: `g1`
- Child name: `orders`

> The partition key(s) ['order_status'] identify each group and are accessible at the group level. Row-level data is accessible via the child collection 'orders'; aggregating over it (e.g. COUNT('orders')) operates on the rows within that group.

### Step 3 — Cross

CROSS joins the current context with the right-hand collection.

- Left: `customers.orders.PARTITION(name='g1', by=order_status)`
- Right: `suppliers.supply_records.PARTITION(name='g2', by=supply_cost)`

> Each row pairs a row from 'g1' with a row from 'g2'. Right-side expressions are accessible in the CROSS context; left-side terms defined with CALCULATE may also be accessible from the parent context.

## Schema

- **Source collection:** `customers`
- **Output columns:** _(none)_
- **Ordering:** _(none)_
- **Limit:** _(none)_
