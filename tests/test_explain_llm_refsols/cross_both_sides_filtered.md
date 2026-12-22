## Key Facts

- **Source collection:** `customers`
- **Limit:** none
- **Data filters:** market_segment == 'BUILDING' AND account_balance > 1000

## Query Summary

Pairs every 'customers.WHERE(market_segment == 'BUILDING')' row with every 'suppliers.WHERE(account_balance > 0)' row, then subcollection filtered to rows where account_balance > 1000.

## Steps

### Step 1 — GlobalContext

Entry point: the graph-level context.


### Step 2 — TableCollection

Accesses the 'customers' collection.

- Collection: `customers`

### Step 3 — Where

Filters rows to those matching the given conditions.

- Condition: `market_segment == 'BUILDING'`

### Step 4 — Cross

CROSS joins the current context with the right-hand collection.

- Left: `customers.WHERE(market_segment == 'BUILDING')`
- Right: `suppliers.WHERE(account_balance > 0)`

> Each row pairs a row from 'customers' with a row from 'suppliers'. Right-side expressions are accessible in the CROSS context; left-side terms defined with CALCULATE may also be accessible from the parent context.

### Step 5 — Where

Filters rows to those matching the given conditions.

- Condition: `account_balance > 1000`

## Schema

- **Source collection:** `customers`
- **Output columns:** _(none)_
- **Ordering:** _(none)_
- **Limit:** _(none)_
