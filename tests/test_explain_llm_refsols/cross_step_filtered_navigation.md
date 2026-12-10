## Key Facts

- **Source collection:** `customers`
- **Output collection:** `orders`
- **Limit:** none
- **Data filters:** market_segment == 'BUILDING'

## Query Summary

Pairs every 'customers.WHERE(market_segment == 'BUILDING').orders' row with every 'suppliers.WHERE(account_balance > 0).supply_records.WHERE(supply_cost > 10)' row, then navigates to 'orders'.

## Steps

### Step 1 — GlobalContext

Entry point: the graph-level context.


### Step 2 — TableCollection

Accesses the 'customers' collection.

- Collection: `customers`

### Step 3 — Where

Filters rows to those matching the given conditions.

- Condition: `market_segment == 'BUILDING'`

### Step 4 — SubCollection

Traverses the 'orders' relationship from 'customers' to 'orders'.

- `customers` → `orders` via `orders`

### Step 5 — Cross

CROSS joins the current context with the right-hand collection.

- Left: `customers.WHERE(market_segment == 'BUILDING').orders`
- Right: `suppliers.WHERE(account_balance > 0).supply_records.WHERE(supply_cost > 10)`

> Each row pairs a row from 'orders' with a row from 'supply_records'. Right-side expressions are accessible in the CROSS context; left-side terms defined with CALCULATE may also be accessible from the parent context.

## Schema

- **Source collection:** `customers`
- **Output columns:** _(none)_
- **Ordering:** _(none)_
- **Limit:** _(none)_
