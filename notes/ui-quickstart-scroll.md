# UI cleanup

- Removed the Quick start panel and its copy/launch JS wiring.
- Kept backend launch/bootstrap APIs.
- Peers and Player roster tables now use `.table-scroll`:
  - max-height 360px
  - vertical/horizontal scroll when content exceeds it
  - fixed minimum table width so wide columns remain usable.

Verified served HTML has no Quick start and uses table-scroll for both tables.
