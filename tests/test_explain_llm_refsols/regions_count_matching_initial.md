## Key Facts

- **Source collection:** `regions`
- **Limit:** none
- **Data filters:** none

## Query Summary

Accesses 'regions', selecting region_name and computing counting regions records as 'n_other_regions', ordered by region_name ascending.

## Steps

### Step 1 — GlobalContext

Entry point: the graph-level context.


### Step 2 — TableCollection

Accesses the 'regions' collection.

- Collection: `regions`

### Step 3 — Calculate

Adds computed expressions to the collection.

- Terms:
  - `region_name` → reference to `name`

### Step 4 — Calculate

Adds computed expressions to the collection.

- Terms:
  - `region_name` → reference
  - `n_other_regions` → COUNT(`regions`) where name != region_name AND SLICE(name, None, 1, None) == SLICE(region_name, None, 1, None)

### Step 5 — OrderBy

Sorts the collection.

- Order by: `region_name` ASC NULLS FIRST

## Schema

- **Source collection:** `regions`
- **Output columns:** `region_name` (string), `n_other_regions` (numeric)
- **Ordering:** `region_name` ASC NULLS FIRST
- **Limit:** _(none)_
