## Key Facts

- **Source collection:** `regions`
- **Output collection:** `nations`
- **Limit:** none
- **Data filters:** none

## Query Summary

Pairs every 'regions.nations' row with every 'lines.order' row, then navigates to 'nations'.

## Steps

### Step 1 — GlobalContext

Entry point: the graph-level context.


### Step 2 — TableCollection

Accesses the 'regions' collection.

- Collection: `regions`

### Step 3 — SubCollection

Traverses the 'nations' relationship from 'regions' to 'nations'.

- `regions` → `nations` via `nations`

### Step 4 — Cross

CROSS joins the current context with the right-hand collection.

- Left: `regions.nations`
- Right: `lines.order`

> Each row pairs a row from 'nations' with a row from 'order'. Right-side expressions are accessible in the CROSS context; left-side terms defined with CALCULATE may also be accessible from the parent context.

## Schema

- **Source collection:** `regions`
- **Output columns:** _(none)_
- **Ordering:** _(none)_
- **Limit:** _(none)_
