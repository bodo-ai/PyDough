## Key Facts

- **Source collection:** `nations`
- **Limit:** none
- **Data filters:** none

## Query Summary

Pairs every 'nations.CALCULATE(left_label=name)' row with every 'regions' row, selecting left_label.

## Steps

### Step 1 — GlobalContext

Entry point: the graph-level context.


### Step 2 — TableCollection

Accesses the 'nations' collection.

- Collection: `nations`

### Step 3 — Calculate

Adds computed expressions to the collection.

- Terms:
  - `left_label` → reference to `name`

### Step 4 — Cross

CROSS joins the current context with the right-hand collection.

- Left: `nations.CALCULATE(left_label=name)`
- Right: `regions`

> Each row pairs a row from 'nations' with a row from 'regions'. Right-side expressions are accessible in the CROSS context; left-side terms defined with CALCULATE may also be accessible from the parent context.

## Schema

- **Source collection:** `nations`
- **Output columns:** _(none)_
- **Ordering:** _(none)_
- **Limit:** _(none)_
