# Session HUD location hash

The session bar's **Ping** block is now **Location** and always displays the
current 64-bit quadtree location key as Base64 (8-byte big-endian, 12 chars including padding).

Flow:

```text
local x,y,z + Earth anchor
  -> 32-bit lon/lat quadtree key
  -> 6-byte big-endian Base64
  -> E:onBeamMMOSetLocation:<base64>
  -> BeamMMONative AddEventHandler
  -> guihooks.trigger("onBeamMMOSetLocation")
  -> BeamMMO Session Angular widget
```

The agent refreshes it every 5 seconds. The Ping event/listener was replaced;
the widget no longer shows milliseconds.

Example current key:

```text
0x1df33a3873c
01 df 33 a3 87 3c
Ad8zo4c8
```

The native asset must be reloaded for the HTML/JS/Lua changes to appear.
