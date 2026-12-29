# Accessibility

People with disabilities should be able to read the fraktor-rs documentation, use its command-line tools, and contribute to the project. A barrier that prevents this is a defect, and we want to hear about it.

## What this covers

- Documentation in the repository: `README.md`, `README.ja.md`, and the pages under `docs/`.
- The documentation site at [docs.fraktor.io](https://docs.fraktor.io/), whose sources are in `website/`.
- Diagnostics from the project's own command-line tools, such as `xtask` and `syn-check`.
- The output of the programs in `examples/`.

## Environments we aim to support

- **Screen readers.** Markdown pages use real headings, lists, and tables. Images need alternative text, and link text says where the link goes.
- **Keyboard-only navigation.** The documentation site has a link that skips to the content. Reading a page or following its links must not require a mouse.
- **High contrast and color blindness.** The site has a light and a dark color scheme and follows the setting of your system. Text and diagnostics must not rely on color alone. The project's own tools state the severity in words, for example `error:` or `warning[...]`.
- **Plain-text terminals.** The examples print plain text, and so do the project's own diagnostics. They stay readable in a log file, on a braille display, or in a terminal without color support.

These are goals for every change to the documentation and the tools. We do not claim conformance with a formal standard such as the Web Content Accessibility Guidelines (WCAG).

## Known limitations

- **Diagrams.** Some design documents use Mermaid diagrams, or diagrams drawn with text characters. A screen reader may read them as source code or as a run of symbols, and not every diagram has a full description beside it.
- **Wide tables.** Several reference pages, including the crate table in the README, use wide tables with long cells. They are hard to follow with a screen reader or at high magnification.
- **Generated pages.** Rustdoc generates the [API reference](https://docs.fraktor.io/api/), and Zensical generates the rest of the site. We use their default layout, search, and keyboard handling, so a fix for a barrier there may have to come from those projects.
- **Colored terminal output.** The check scripts also run Cargo, Quint, and other tools that can add ANSI colors and formatting. To turn the colors off, set `NO_COLOR=1` and `CARGO_TERM_COLOR=never`.

If one of these limitations blocks you, report it. A report helps us decide what to fix first.

## Report an accessibility barrier

[Open an issue with the `accessibility` label](https://github.com/fraktor-io/fraktor-rs/issues/new?labels=accessibility). GitHub lets only some accounts set labels. If the link fails or the label is missing, [choose an issue template](https://github.com/fraktor-io/fraktor-rs/issues/new/choose) and start the title with "Accessibility:". A maintainer then adds the label.

Tell us:

- The page, command, or example where you met the barrier.
- What you tried to do, and what happened instead.
- The assistive technology, browser, terminal, and operating system that you use, if they matter.
- A format or a change that would work for you, if you know one.

You do not need to say anything about your disability or your health. Issues are public, so leave out personal details.

This project is maintained by an individual, so responses are best effort. If a fix takes time, ask in the issue for the information in another form, such as a text description of a diagram.

## Contribute an improvement

Accessibility fixes are welcome, and small ones are too. Alternative text, a clearer heading, or a description beside a diagram all help. See [CONTRIBUTING.md](CONTRIBUTING.md) to get started.
