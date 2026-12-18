## Key Facts

- **Source collection:** _(none)_
- **Limit:** none
- **Data filters:** none

## Query Summary

Pairs every 'CALCULATE(a='foo')' row with every 'CALCULATE(b='bar').CROSS(CALCULATE(c='fizz'))' row, selecting a, b, c, d, e, f, g.

## Steps

### Step 1 — GlobalContext

Entry point: the graph-level context.


### Step 2 — Calculate

Adds computed expressions to the collection.

- Terms:
  - `a` → 'foo'

### Step 3 — Cross

CROSS joins the current context with the right-hand collection.

- Left: `CALCULATE(a='foo')`
- Right: `CALCULATE(b='bar').CROSS(CALCULATE(c='fizz'))`

> Each row pairs a row from 'TPCH' with a row from 'TPCH'. Right-side expressions are accessible in the CROSS context; left-side terms defined with CALCULATE may also be accessible from the parent context.

### Step 4 — Cross

CROSS joins the current context with the right-hand collection.

- Left: `CALCULATE(a='foo').CROSS(CALCULATE(b='bar').CROSS(CALCULATE(c='fizz')))`
- Right: `CALCULATE(d='buzz').CROSS(CALCULATE(e='foobar')).CROSS(CALCULATE(f='fizzbuzz').CROSS(CALCULATE(g='yay')))`

> Each row pairs a row from 'TPCH' with a row from 'TPCH'. Right-side expressions are accessible in the CROSS context; left-side terms defined with CALCULATE may also be accessible from the parent context.

### Step 5 — Calculate

Adds computed expressions to the collection.

- Terms:
  - `a` → reference
  - `b` → reference
  - `c` → reference
  - `d` → reference
  - `e` → reference
  - `f` → reference
  - `g` → reference

## Schema

- **Source collection:** _(none)_
- **Output columns:** `a` (string), `b` (string), `c` (string), `d` (string), `e` (string), `f` (string), `g` (string)
- **Ordering:** _(none)_
- **Limit:** _(none)_
