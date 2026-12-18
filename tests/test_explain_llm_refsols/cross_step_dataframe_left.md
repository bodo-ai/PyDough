## Key Facts

- **Source collection:** `scores`
- **Limit:** none
- **Data filters:** none

## Query Summary

Pairs every 'scores' row with every 'nations' row.

## Steps

### Step 1 — GlobalContext

Entry point: the graph-level context.


### Step 2 — UserGeneratedCollection

Accesses user-generated DataFrame collection 'scores' (1 row(s), columns: row_id, score).

- Name: `scores`
- Rows: 1
- Columns: `row_id`, `score`

### Step 3 — Cross

CROSS joins the current context with the right-hand collection.

- Left: `scores`
- Right: `nations`

> Each row pairs a row from 'scores' with a row from 'nations'. Right-side expressions are accessible in the CROSS context; left-side terms defined with CALCULATE may also be accessible from the parent context.

## Schema

- **Source collection:** `scores`
- **Output columns:** _(none)_
- **Ordering:** _(none)_
- **Limit:** _(none)_
