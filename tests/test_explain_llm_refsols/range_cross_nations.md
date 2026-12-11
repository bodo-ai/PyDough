## Key Facts

- **Source collection:** `r`
- **Limit:** none
- **Data filters:** none

## Query Summary

Pairs every 'r' row with every 'nations' row, selecting name.

## Steps

### Step 1 — GlobalContext

Entry point: the graph-level context.


### Step 2 — UserGeneratedCollection

Accesses user-generated range collection 'r' (range(1, 4), column 'n').

- Name: `r`
- Range: `range(1, 4)` in column `n`

### Step 3 — Cross

CROSS joins the current context with the right-hand collection.

- Left: `r`
- Right: `nations`

> Each row pairs a row from 'r' with a row from 'nations'. Right-side expressions are accessible in the CROSS context; left-side terms defined with CALCULATE may also be accessible from the parent context.

### Step 4 — Calculate

Adds computed expressions to the collection.

- Terms:
  - `name` → reference

## Schema

- **Source collection:** `r`
- **Output columns:** `name` (string)
- **Ordering:** _(none)_
- **Limit:** _(none)_
