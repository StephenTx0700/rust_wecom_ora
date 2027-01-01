/// UTF-8 与 Markdown 代码块安全的长消息分片器
///
/// 企微单条文本/Markdown 回复受字节数限制。
/// 此分片器保证：
/// 1. 绝不在多字节 UTF-8 字符中间截断（中文安全）；
/// 2. 尽量在空行 / 换行符处断点；
/// 3. 若被迫在 fenced code block（三个及以上反引号或波浪线围栏）内切分，自动在当前片结尾补闭合围栏，
///    下一片开头按原围栏字符与语言标记重开围栏；
/// 4. 预算中计入待追加的闭合围栏字节数，保证补上围栏后仍不超过上限；
/// 5. 不删除代码缩进与行尾空白等有意义的空白。

#[derive(Debug, Clone, PartialEq, Eq)]
struct Fence {
    ch: char,
    len: usize,
    /// 开启围栏行去掉前导空白后的原文（如 ```rust），用于下一片重开围栏
    opener: String,
}

/// 解析围栏行：返回 (围栏字符, 围栏长度, 其后的 info 字符串)。
fn fence_info(line: &str) -> Option<(char, usize, &str)> {
    let t = line.trim_start();
    let ch = t.chars().next()?;
    if ch != '\u{60}' && ch != '~' {
        return None;
    }
    let len = t.chars().take_while(|c| *c == ch).count();
    if len < 3 {
        return None;
    }
    let rest = &t[len..];
    // 反引号围栏的 info 字符串中不能再出现反引号
    if ch == '\u{60}' && rest.contains('\u{60}') {
        return None;
    }
    Some((ch, len, rest))
}

fn is_closing_fence(line: &str, fence: &Fence) -> bool {
    match fence_info(line) {
        Some((ch, len, rest)) => ch == fence.ch && len >= fence.len && rest.trim().is_empty(),
        None => false,
    }
}

fn opening_fence(line: &str) -> Option<Fence> {
    let (ch, len, _) = fence_info(line)?;
    Some(Fence {
        ch,
        len,
        opener: line.trim().to_string(),
    })
}

fn closing_marker(fence: &Fence) -> String {
    fence.ch.to_string().repeat(fence.len)
}

/// 当前片若处于围栏内，收尾时需要追加的 "\n" + 闭合围栏 字节数。
fn closing_overhead(open: &Option<Fence>) -> usize {
    open.as_ref().map(|f| 1 + f.len).unwrap_or(0)
}

pub fn split_markdown_utf8(input: &str, max_bytes: usize) -> Vec<String> {
    if input.trim().is_empty() {
        return Vec::new();
    }
    // 仅去掉整体首尾的空行，保留首行缩进
    let text = input.trim_matches(|c| c == '\n' || c == '\r');
    if text.len() <= max_bytes {
        return vec![text.to_string()];
    }

    let safe_limit = max_bytes.max(8);
    let mut chunks: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut open: Option<Fence> = None;

    for line in text.split_inclusive('\n') {
        let body = line.trim_end_matches(['\n', '\r']);
        // 单行本身（含围栏包装开销）超出上限：先收尾当前片，再把该行按字符边界拆开
        let wrap_overhead = open
            .as_ref()
            .map(|f| f.opener.len() + 1 + 1 + f.len)
            .unwrap_or(0);
        if body.len() + wrap_overhead > safe_limit {
            flush_current(&mut chunks, &mut current, &open);
            if let Some(f) = &open {
                let piece_limit = safe_limit
                    .saturating_sub(f.opener.len() + 1 + 1 + f.len)
                    .max(16);
                for piece in split_single_line_utf8(body, piece_limit) {
                    chunks.push(format!("{}\n{}\n{}", f.opener, piece, closing_marker(f)));
                }
            } else {
                let mut pieces = split_single_line_utf8(body, safe_limit);
                if line.ends_with('\n') {
                    if let Some(last) = pieces.last_mut() {
                        last.push('\n');
                    }
                }
                chunks.extend(pieces);
            }
            // 仍处于围栏内：下一片开头重开围栏
            if let Some(f) = &open {
                current.push_str(&f.opener);
                current.push('\n');
            }
            continue;
        }

        if !current.is_empty()
            && current.len() + line.len() + closing_overhead(&open) > safe_limit
        {
            flush_current(&mut chunks, &mut current, &open);
            if let Some(f) = &open {
                current.push_str(&f.opener);
                current.push('\n');
            }
        }

        match &open {
            Some(f) => {
                if is_closing_fence(body, f) {
                    open = None;
                }
            }
            None => {
                open = opening_fence(body);
            }
        }
        current.push_str(line);
    }

    flush_current(&mut chunks, &mut current, &open);
    chunks
}

/// 按首片上限切出第 1 片（Markdown 感知），其余分片按原顺序用换行拼接后返回，供后续按常规分片大小继续切分。
pub fn split_markdown_head(content: &str, first_max_bytes: usize) -> (String, Option<String>) {
    if content.len() <= first_max_bytes {
        return (content.to_string(), None);
    }
    let mut parts = split_markdown_utf8(content, first_max_bytes);
    if parts.is_empty() {
        return (String::new(), None);
    }
    let head = parts.remove(0);
    if parts.is_empty() {
        (head, None)
    } else {
        let mut rest = String::new();
        let mut prev_end_nl = head.ends_with('\n');
        let mut prev_closed_fence = head
            .lines()
            .last()
            .map(|l| {
                let t = l.trim_start();
                t.starts_with("```") || t.starts_with("~~~")
            })
            .unwrap_or(false);
        for part in parts {
            let starts_fence = part.starts_with('\u{60}') || part.starts_with('~');
            if !prev_end_nl && (starts_fence || prev_closed_fence) {
                rest.push('\n');
            }
            prev_end_nl = part.ends_with('\n');
            prev_closed_fence = part
                .lines()
                .last()
                .map(|l| {
                    let t = l.trim_start();
                    t.starts_with("```") || t.starts_with("~~~")
                })
                .unwrap_or(false);
            rest.push_str(&part);
        }
        (head, Some(rest))
    }
}

fn flush_current(chunks: &mut Vec<String>, current: &mut String, open: &Option<Fence>) {
    if current.trim().is_empty() {
        current.clear();
        return;
    }
    // keep trailing newline so head and rest can be concatenated verbatim
    let mut out = current.trim_end_matches('\r').to_string();
    if open.is_some() {
        out = out.trim_end_matches('\n').to_string();
    }
    if let Some(f) = open {
        out.push('\n');
        out.push_str(&closing_marker(f));
    }
    chunks.push(out);
    current.clear();
}

fn split_single_line_utf8(line: &str, max_bytes: usize) -> Vec<String> {
    let mut out = Vec::new();
    let mut start = 0;
    while start < line.len() {
        let mut end = (start + max_bytes).min(line.len());
        while end > start && !line.is_char_boundary(end) {
            end -= 1;
        }
        if end == start {
            let ch_len = line[start..].chars().next().map(|c| c.len_utf8()).unwrap_or(1);
            end = (start + ch_len).min(line.len());
        }
        out.push(line[start..end].to_string());
        start = end;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fence_balanced(p: &str) -> bool {
        let mut open: Option<Fence> = None;
        for line in p.lines() {
            match &open {
                Some(f) => {
                    if is_closing_fence(line, f) {
                        open = None;
                    }
                }
                None => open = opening_fence(line),
            }
        }
        open.is_none()
    }

    #[test]
    fn preserves_utf8_and_fenced_code_blocks() {
        let mut md = String::from("分析结果如下：\n```rust\n");
        for i in 0..40 {
            md.push_str(&format!("let line_{i} = \"中文代码注释第 {i} 行\";\n"));
        }
        md.push_str("```\n结束。");

        let parts = split_markdown_utf8(&md, 320);
        assert!(parts.len() > 2);
        for p in &parts {
            assert!(p.len() <= 320, "chunk too large: {}", p.len());
            assert!(fence_balanced(p), "unbalanced fence in chunk:\n{p}");
        }
    }

    #[test]
    fn splits_long_chinese_single_line_safely() {
        let line = "企微长文本".repeat(60);
        let parts = split_markdown_utf8(&line, 100);
        assert!(parts.len() >= 3);
        let joined = parts.concat();
        assert_eq!(joined, line);
    }

    #[test]
    fn long_line_inside_code_block_reopens_fence_for_following_lines() {
        let long = "x".repeat(400);
        let md = format!("```py\nshort_before = 1\n{long}\n    indented_after = 2\nprint(3)\n```\n完");
        let parts = split_markdown_utf8(&md, 120);
        assert!(parts.len() >= 4);
        for p in &parts {
            assert!(fence_balanced(p), "unbalanced:\n{p}");
        }
        let joined = parts.join("\n");
        assert!(joined.contains("    indented_after = 2"), "缩进必须保留:\n{joined}");
        let after = parts
            .iter()
            .find(|p| p.contains("indented_after"))
            .expect("应包含后续代码行");
        assert!(after.starts_with("```py"), "后续代码片应重开围栏:\n{after}");
    }

    #[test]
    fn tilde_fences_are_supported_and_reopened_with_tildes() {
        let mut md = String::from("~~~bash\n");
        for i in 0..30 {
            md.push_str(&format!("echo 第{i}行\n"));
        }
        md.push_str("~~~\n");
        let parts = split_markdown_utf8(&md, 100);
        assert!(parts.len() > 2);
        for p in &parts {
            assert!(fence_balanced(p), "unbalanced:\n{p}");
            assert!(!p.contains("```"), "波浪线围栏不应被改成反引号:\n{p}");
        }
        assert!(parts[1].starts_with("~~~bash"));
    }

    #[test]
    fn closing_fence_overhead_is_counted_in_budget() {
        let mut md = String::from("```\n");
        for _ in 0..50 {
            md.push_str("abcdefghij\n");
        }
        md.push_str("```");
        for limit in [64usize, 80, 97, 130] {
            for p in split_markdown_utf8(&md, limit) {
                assert!(p.len() <= limit, "limit {limit}, chunk {} bytes:\n{p}", p.len());
            }
        }
    }

    #[test]
    fn head_split_is_markdown_aware() {
        let mut md = String::from("开头\n```rust\n");
        for i in 0..60 {
            md.push_str(&format!("let v{i} = {i};\n"));
        }
        md.push_str("```\n结尾");
        let (head, rest) = split_markdown_head(&md, 200);
        assert!(head.len() <= 200);
        assert!(fence_balanced(&head), "首片围栏应闭合:\n{head}");
        let rest = rest.expect("应有溢出");
        assert!(rest.trim_start().starts_with("```rust"), "溢出部分应重开围栏:\n{rest}");
        let (h2, r2) = split_markdown_head("短", 200);
        assert_eq!(h2, "短");
        assert!(r2.is_none());
    }

    #[test]
    fn head_split_separates_closing_fence_from_following_prose() {
        let mut md = String::from("```txt\n");
        for i in 0..20 {
            md.push_str(&format!("line_{i:02}\n"));
        }
        md.push_str("```\n结尾说明");
        let (head, rest) = split_markdown_head(&md, 60);
        assert!(fence_balanced(&head), "head:\n{head}");
        let rest = rest.expect("应有溢出");
        assert!(
            !rest.contains("```结尾"),
            "闭合围栏不得直接粘连后续正文:\n{rest}"
        );
    }
}
