## Key Facts

- **Source collection:** `r`
- **Limit:** none
- **Data filters:** n > 1

## Query Summary

Pairs every 'r.WHERE(n > 1)' row with every 'nations' row.

## Steps

### Step 1 — GlobalContext

Entry point: the graph-level context.


### Step 2 — UserGeneratedCollection

Accesses user-generated range collection 'r' (range(1, 4), column 'n').

- Name: `r`
- Range: `range(1, 4)` in column `n`

### Step 3 — Where

Filters rows to those matching the given conditions.

- Condition: `n > 1`

### Step 4 — Cross

CROSS joins the current context with the right-hand collection.

- Left: `r.WHERE(n > 1)`
- Right: `nations`

> Each row pairs a row from 'r' with a row from 'nations'. Right-side expressions are accessible in the CROSS context; left-side terms defined with CALCULATE may also be accessible from the parent context.

## Schema

- **Source collection:** `r`
- **Output columns:** _(none)_
- **Ordering:** _(none)_
- **Limit:** _(none)_
