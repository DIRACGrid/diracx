## Adding a router

To add a router there are two steps:

1. Create a module in `diracx.routers` for the given service.
2. Add an entry to the `diracx.routers.services` entrypoint.
3. Do not forget the Access Policy (see chapter lower down)

We'll now make a `/parking/` router which contains information store in the `DummyDB`.

### Creating the router submodule

TODO: This isn't yet documented here however see `diracx.routers.auth.well_known` for an example.

### Defining the new router in the `diracx.routers.services` entrypoint

Modify the package's `pyproject.toml`

```toml
[project.entry-points."diracx.routers.services"]
parking = "diracx.routers.parking:router"
```

This will prefix the routes with `/parking/` and mark them with the `"parking"` tag in the OpenAPI spec.

If it makes sense for an installation to go without the router, declare a `parking` system in the `diracx.systems` entrypoint. The router and the tasks of the `diracx.tasks.parking` entrypoint group can then be switched with `DIRACX_SYSTEM_PARKING_ENABLED`:

```toml
[project.entry-points."diracx.systems"]
parking = "diracx.core.systems:PARKING"
```

where `PARKING = System()` from `diracx.core.systems`. `System(enabled_by_default=False)` makes a system opt-in, and `System(requires=frozenset({"transformations"}))` refuses to start when the system is enabled but `transformations` is not. Without a system, the router is always enabled.
