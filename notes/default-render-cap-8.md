# Default remote render cap

Default `max_render_cars` is now **8** (was 1).

- CLI: `--max-render-cars 8`; `0` still means all.
- Dashboard changes persist `auto_render=false` and the selected cap.
- Existing persisted configs keep their saved value; a fresh config starts at 8.
