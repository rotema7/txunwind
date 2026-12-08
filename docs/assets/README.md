# Launch assets

## Demo

- `docs/assets/demo.cast` is an asciinema recording of `uv run txunwind demo` (no API keys, local fake services).
- `docs/assets/demo.gif` is that recording, rendered with [agg](https://github.com/asciinema/agg) 1.9.0.
- `assets/demo.svg` is an older static sketch. The README uses the GIF.

Play the cast locally:

```bash
asciinema play docs/assets/demo.cast
```

GitHub does not play `.cast` files inline.

There is no recording yet of `txunwind demo --dry-run`. That is listed in `.github/good-first-issues.md`.

## Social preview

- `docs/assets/social-preview.png` is a 1280x640 draft (GitHub's social preview size).
- It is a plain text card: the name, one sentence, `0.1.0 alpha`, the demo command, and `txunwind.dev`.
- No third-party logos.
- GitHub does not read this file from the repo. Upload it under Settings, Social preview, or replace the draft first.
