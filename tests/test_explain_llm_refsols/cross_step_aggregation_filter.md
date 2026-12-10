## Key Facts

- **Source collection:** `nations`
- **Limit:** none
- **Data filters:** none

## Query Summary

Pairs every 'nations' row with every 'customers.WHERE(COUNT(orders.WHERE(total_price > 1000)) > 0)' row.

## Steps

### Step 1 — GlobalContext

Entry point: the graph-level context.


### Step 2 — TableCollection

Accesses the 'nations' collection.

- Collection: `nations`

### Step 3 — Cross

CROSS joins the current context with the right-hand collection.

- Left: `nations`
- Right: `customers.WHERE(COUNT(orders.WHERE(total_price > 1000)) > 0)`

> Each row pairs a row from 'nations' with a row from 'customers'. Right-side expressions are accessible in the CROSS context; left-side terms defined with CALCULATE may also be accessible from the parent context.

## Schema

- **Source collection:** `nations`
- **Output columns:** _(none)_
- **Ordering:** _(none)_
- **Limit:** _(none)_
