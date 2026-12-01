// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! [banner] DBinvent's logo, drawn after dbinvent.com's: one file, the same in every DBinvent
//! binary - copied over from its source, so a change made in a copy is overwritten. The product
//! and its version, "Powered by DBinvent:", the logo and the slogan, on standard error and only
//! on a console run (stderr a terminal), so a service's log, piped output and `-V` stay as they were

/// the logo's rows, each as wide as its frame
pub(crate) const LOGO: [&str; 12] = [
    "╔════════════════════════════╗",
    "║   ███████╗  ███████╗   2 2 ║",
    "║   ██╔═══██╗ ██╔═══██╗  0 0 ║",
    "║   ██║   ██║ ███████╔╝  1 2 ║",
    "║   ██║   ██║ ██╔═══██╗  9 6 ║",
    "║ _ ███████╔╝ ███████╔╝  _(c)║",
    "║(_)╚══════╝  ╚══════╝  | |  ║",
    "║___  ____   _____ _ __ | |_ ║",
    "║| | '_ \\ \\ / / _ \\ '_ \\| __|║",
    "║| | | | \\ V /  __/ | | | |_ ║",
    "║|_|_| |_|\\_/ \\___|_| |_|\\__|║",
    "╚════════════════════════════╝"
];

/// the product and its version, "Powered by DBinvent:", the logo, and the slogan under it -
/// nothing printed beside the logo
pub(crate) fn banner(product: &str) -> String {
    let mut b = format!("{} {}\nPowered by DBinvent:\n\n", product, env!("CARGO_PKG_VERSION"));
    for l in LOGO.iter() {
        b.push_str(l.trim_end());
        b.push('\n');
    }
    b.push_str("\nThe infinite-scale Postgres cluster and app server - check DBinvent.com\n");
    b
}

/// the banner on standard error, when it is a terminal
pub(crate) fn show(product: &str) {
    if std::io::IsTerminal::is_terminal(&std::io::stderr()) {
        eprint!("{}", banner(product));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// [banner] the product and its version, "Powered by DBinvent:", the logo of dbinvent.com -
    /// its frame, the D and the B, "invent" under them - and the slogan; every logo row a line
    /// of its own, as wide as the frame
    #[test]
    fn banner_shows_the_product_the_logo_and_the_slogan() {
        let b = banner("Product");
        let lines: Vec<&str> = b.lines().collect();
        assert_eq!(lines[0], format!("Product {}", env!("CARGO_PKG_VERSION")), "{}", b);
        assert_eq!(lines[1], "Powered by DBinvent:", "{}", b);
        assert!(b.contains("╔═══") && b.contains("███████╗") && b.contains("\\_/") && b.contains("╚═══"), "{}", b);
        assert!(b.trim_end().ends_with("Postgres cluster and app server - check DBinvent.com"), "{}", b);
        assert!(LOGO.iter().all(|l| l.chars().count() == LOGO[0].chars().count()), "{:?}", LOGO);
        assert!(LOGO.iter().all(|l| lines.contains(&l.trim_end())), "{}", b);
    }
}
