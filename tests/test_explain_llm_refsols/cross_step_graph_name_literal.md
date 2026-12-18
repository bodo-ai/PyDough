## Key Facts

- **Source collection:** `nations`
- **Limit:** none
- **Data filters:** name == 'TPCH.regions'

## Query Summary

Pairs every 'nations.WHERE(name == 'TPCH.regions')' row with every 'regions' row.

## Steps

### Step 1 — GlobalContext

Entry point: the graph-level context.


### Step 2 — TableCollection

Accesses the 'nations' collection.

- Collection: `nations`

### Step 3 — Where

Filters rows to those matching the given conditions.

- Condition: `name == 'TPCH.regions'`

### Step 4 — Cross

CROSS joins the current context with the right-hand collection.

- Left: `nations.WHERE(name == 'TPCH.regions')`
- Right: `regions`

> Each row pairs a row from 'nations' with a row from 'regions'. Right-side expressions are accessible in the CROSS context; left-side terms defined with CALCULATE may also be accessible from the parent context.

## Schema

- **Source collection:** `nations`
- **Output columns:** _(none)_
- **Ordering:** _(none)_
- **Limit:** _(none)_
