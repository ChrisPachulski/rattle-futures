//! Cargo builds `src/plain/`, and Rattle the `.rt` files. They are the same code but for the contracts.

/// The lines of code, without contracts, comments, and how they are laid out.
fn code(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(line) = rest.lines().next() {
        let trimmed = line.trim();
        let word = trimmed.split([' ', '(', ';']).next().unwrap();
        if ["ghost", "ensures", "requires"].contains(&word) {
            // Up to the end of its braces, and of a `ghost` line's other ones.
            let (mut depth, mut end) = (0, 0);
            for (at, c) in rest.char_indices() {
                match c {
                    '{' => depth += 1,
                    '}' => depth -= 1,
                    _ => {}
                }
                let is_over = depth == 0 && if word == "ghost" { c == ';' } else { c == '}' };
                if is_over {
                    end = at + 1;
                    break;
                }
            }
            assert!(end > 0, "{line}");
            rest = &rest[end..];
            continue;
        }
        if !trimmed.starts_with("//") && !trimmed.starts_with("#![dialect") {
            out.push_str(&trimmed.replace("final fn", "fn").replace("<level m>", ""));
        }
        rest = rest.get(line.len() + 1..).unwrap_or("");
    }
    out.split_whitespace().collect::<String>()
}

#[test]
fn twins_are_the_same() {
    for name in ["both", "stream"] {
        let read = |path: String| std::fs::read_to_string(path).unwrap();
        let proved = read(format!("../src/{name}.rt"));
        let plain = read(format!("../src/plain/{name}.rs"));
        assert!(proved.contains("ensures") && !plain.contains("ensures"));
        let (proved, plain) = (code(&proved), code(&plain));
        assert!(plain.len() > 2_000);
        assert!(proved == plain, "{name}");
    }
}
