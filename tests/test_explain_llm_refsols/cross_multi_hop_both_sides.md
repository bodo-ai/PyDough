## Key Facts

- **Source collection:** `customers`
- **Output collection:** `orders`
- **Limit:** none
- **Data filters:** none

## Query Summary

Pairs every 'customers.orders' row with every 'suppliers.supply_records' row, then navigates to 'orders'.

## Steps

### Step 1 — GlobalContext

Entry point: the graph-level context.


### Step 2 — TableCollection

Accesses the 'customers' collection.

- Collection: `customers`

### Step 3 — SubCollection

Traverses the 'orders' relationship from 'customers' to 'orders'.

- `customers` → `orders` via `orders`

### Step 4 — Cross

CROSS joins the current context with the right-hand collection.

- Left: `customers.orders`
- Right: `suppliers.supply_records`

> Each row pairs a row from 'orders' with a row from 'supply_records'. Right-side expressions are accessible in the CROSS context; left-side terms defined with CALCULATE may also be accessible from the parent context.

## Schema

- **Source collection:** `customers`
- **Output columns:** _(none)_
- **Ordering:** _(none)_
- **Limit:** _(none)_
