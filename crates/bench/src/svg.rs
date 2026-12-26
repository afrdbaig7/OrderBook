//! Dependency-free vector SVG chart generator for benchmark proof bundles.
//!
//! Renders clean, high-contrast charts with explicit axes, tick labels, legends,
//! and exact data values readable on both dark and light GitHub themes.

use std::fmt::Write as _;

const BG: &str = "#0d1117";
const PANEL: &str = "#161b22";
const GRID: &str = "#30363d";
const TEXT: &str = "#e6edf3";
const MUTED: &str = "#8b949e";
const COLORS: [&str; 4] = ["#3fb950", "#58a6ff", "#f0883e", "#f85149"];

fn escape_xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// Renders a grouped horizontal or vertical bar chart SVG.
pub fn bar_chart_svg(
    title: &str,
    subtitle: &str,
    y_unit: &str,
    categories: &[String],
    series_names: &[&str],
    series_values: &[Vec<f64>],
    log_scale: bool,
) -> String {
    let w = 860f64;
    let h = 420f64;
    let pad_l = 86f64;
    let pad_r = 36f64;
    let pad_t = 76f64;
    let pad_b = 76f64;
    let plot_w = w - pad_l - pad_r;
    let plot_h = h - pad_t - pad_b;

    let mut min_v = f64::INFINITY;
    let mut max_v = 0.0f64;
    for sv in series_values {
        for &v in sv {
            if v > 0.0 {
                min_v = min_v.min(v);
                max_v = max_v.max(v);
            }
        }
    }
    if !min_v.is_finite() {
        min_v = 1.0;
    }
    if max_v <= 0.0 {
        max_v = 10.0;
    }

    let (y_min_t, y_max_t) = if log_scale {
        let lo = (min_v.max(0.1)).log10().floor();
        let hi = (max_v * 1.35).log10().ceil().max(lo + 1.0);
        (lo, hi)
    } else {
        (0.0, max_v * 1.18)
    };

    let map_y = |v: f64| -> f64 {
        let t = if log_scale {
            let lv = v.max(10f64.powf(y_min_t)).log10();
            (lv - y_min_t) / (y_max_t - y_min_t)
        } else {
            (v - y_min_t) / (y_max_t - y_min_t)
        };
        pad_t + plot_h * (1.0 - t.clamp(0.0, 1.0))
    };

    let mut out = String::new();
    let _ = writeln!(
        out,
        r#"<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}" font-family="ui-monospace,SFMono-Regular,Menlo,monospace">"#
    );
    let _ = writeln!(
        out,
        r#"<rect width="{w}" height="{h}" rx="10" fill="{BG}"/>"#
    );
    let _ = writeln!(
        out,
        r#"<rect x="{pad_l}" y="{pad_t}" width="{plot_w}" height="{plot_h}" rx="4" fill="{PANEL}" stroke="{GRID}"/>"#
    );
    let _ = writeln!(
        out,
        r#"<text x="{pad_l}" y="30" fill="{TEXT}" font-size="16" font-weight="700">{}</text>"#,
        escape_xml(title)
    );
    let _ = writeln!(
        out,
        r#"<text x="{pad_l}" y="50" fill="{MUTED}" font-size="11">{}</text>"#,
        escape_xml(subtitle)
    );

    // Legend top-right
    let mut lx = w - pad_r;
    for (i, name) in series_names.iter().enumerate().rev() {
        let label_w = name.len() as f64 * 6.8 + 26.0;
        lx -= label_w;
        let color = COLORS[i % COLORS.len()];
        let _ = writeln!(
            out,
            r#"<rect x="{lx:.1}" y="19" width="10" height="10" rx="2" fill="{color}"/>"#
        );
        let _ = writeln!(
            out,
            r#"<text x="{:.1}" y="28" fill="{TEXT}" font-size="11">{}</text>"#,
            lx + 15.0,
            escape_xml(name)
        );
    }

    // Horizontal gridlines
    if log_scale {
        let mut p = y_min_t.round() as i32;
        let end_p = y_max_t.round() as i32;
        while p <= end_p {
            let val = 10f64.powi(p);
            let y = map_y(val);
            let _ = writeln!(
                out,
                r#"<line x1="{pad_l}" y1="{y:.1}" x2="{:.1}" y2="{y:.1}" stroke="{GRID}" stroke-dasharray="3,3"/>"#,
                pad_l + plot_w
            );
            let label = if val >= 1_000_000.0 {
                format!("{:.0}M", val / 1_000_000.0)
            } else if val >= 1_000.0 {
                format!("{:.0}k", val / 1_000.0)
            } else {
                format!("{val:.0}")
            };
            let _ = writeln!(
                out,
                r#"<text x="{:.1}" y="{:.1}" text-anchor="end" fill="{MUTED}" font-size="10">{label}</text>"#,
                pad_l - 8.0,
                y + 3.5
            );
            p += 1;
        }
    } else {
        for step in 0..=4 {
            let val = y_max_t * (step as f64 / 4.0);
            let y = map_y(val);
            let _ = writeln!(
                out,
                r#"<line x1="{pad_l}" y1="{y:.1}" x2="{:.1}" y2="{y:.1}" stroke="{GRID}" stroke-dasharray="3,3"/>"#,
                pad_l + plot_w
            );
            let label = if val >= 1_000_000.0 {
                format!("{:.1}M", val / 1_000_000.0)
            } else if val >= 1_000.0 {
                format!("{:.1}k", val / 1_000.0)
            } else if val >= 10.0 {
                format!("{val:.0}")
            } else {
                format!("{val:.1}")
            };
            let _ = writeln!(
                out,
                r#"<text x="{:.1}" y="{:.1}" text-anchor="end" fill="{MUTED}" font-size="10">{label}</text>"#,
                pad_l - 8.0,
                y + 3.5
            );
        }
    }

    // Y-axis unit label
    let _ = writeln!(
        out,
        r#"<text x="18" y="{:.1}" fill="{MUTED}" font-size="11" transform="rotate(-90 18 {:.1})" text-anchor="middle">{}</text>"#,
        pad_t + plot_h / 2.0,
        pad_t + plot_h / 2.0,
        escape_xml(y_unit)
    );

    // Bars
    let n_cat = categories.len().max(1);
    let n_ser = series_values.len().max(1);
    let group_w = plot_w / n_cat as f64;
    let bar_w = (group_w * 0.72 / n_ser as f64).min(48.0);
    let inner_w = bar_w * n_ser as f64 + (n_ser.saturating_sub(1) as f64 * 4.0);

    for (ci, cat) in categories.iter().enumerate() {
        let gx = pad_l + ci as f64 * group_w + (group_w - inner_w) / 2.0;
        for (si, sv) in series_values.iter().enumerate() {
            let v = sv.get(ci).copied().unwrap_or(0.0);
            let x = gx + si as f64 * (bar_w + 4.0);
            let y = map_y(v);
            let bh = (pad_t + plot_h - y).max(2.0);
            let color = COLORS[si % COLORS.len()];
            let _ = writeln!(
                out,
                r#"<rect x="{x:.1}" y="{y:.1}" width="{bar_w:.1}" height="{bh:.1}" rx="2" fill="{color}" fill-opacity="0.9"/>"#
            );
            let v_lbl = if v >= 1_000_000.0 {
                format!("{:.2}M", v / 1_000_000.0)
            } else if v >= 10_000.0 {
                format!("{:.0}k", v / 1_000.0)
            } else if v >= 100.0 {
                format!("{v:.0}")
            } else {
                format!("{v:.1}")
            };
            let _ = writeln!(
                out,
                r#"<text x="{:.1}" y="{:.1}" text-anchor="middle" fill="{TEXT}" font-size="9">{v_lbl}</text>"#,
                x + bar_w / 2.0,
                (y - 5.0).max(pad_t + 10.0)
            );
        }
        let cx = pad_l + (ci as f64 + 0.5) * group_w;
        let _ = writeln!(
            out,
            r#"<text x="{cx:.1}" y="{:.1}" text-anchor="middle" fill="{TEXT}" font-size="10">{}</text>"#,
            pad_t + plot_h + 22.0,
            escape_xml(cat)
        );
    }

    let _ = writeln!(out, "</svg>");
    out
}

/// Renders a multi-series line chart SVG (ideal for hockey-stick & depth scaling curves).
pub fn line_chart_svg(
    title: &str,
    subtitle: &str,
    y_unit: &str,
    x_labels: &[String],
    series_names: &[&str],
    series_values: &[Vec<f64>],
    log_scale: bool,
) -> String {
    let w = 860f64;
    let h = 420f64;
    let pad_l = 86f64;
    let pad_r = 36f64;
    let pad_t = 76f64;
    let pad_b = 76f64;
    let plot_w = w - pad_l - pad_r;
    let plot_h = h - pad_t - pad_b;

    let mut min_v = f64::INFINITY;
    let mut max_v = 0.0f64;
    for sv in series_values {
        for &v in sv {
            if v > 0.0 {
                min_v = min_v.min(v);
                max_v = max_v.max(v);
            }
        }
    }
    if !min_v.is_finite() {
        min_v = 1.0;
    }
    if max_v <= 0.0 {
        max_v = 10.0;
    }

    let (y_min_t, y_max_t) = if log_scale {
        let lo = (min_v.max(0.1)).log10().floor();
        let hi = (max_v * 1.4).log10().ceil().max(lo + 1.0);
        (lo, hi)
    } else {
        (0.0, max_v * 1.18)
    };

    let map_y = |v: f64| -> f64 {
        let t = if log_scale {
            (v.max(10f64.powf(y_min_t)).log10() - y_min_t) / (y_max_t - y_min_t)
        } else {
            (v - y_min_t) / (y_max_t - y_min_t)
        };
        pad_t + plot_h * (1.0 - t.clamp(0.0, 1.0))
    };

    let n_x = x_labels.len().max(2);
    let map_x = |i: usize| -> f64 { pad_l + plot_w * (i as f64 / (n_x - 1) as f64) };

    let mut out = String::new();
    let _ = writeln!(
        out,
        r#"<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}" font-family="ui-monospace,SFMono-Regular,Menlo,monospace">"#
    );
    let _ = writeln!(
        out,
        r#"<rect width="{w}" height="{h}" rx="10" fill="{BG}"/>"#
    );
    let _ = writeln!(
        out,
        r#"<rect x="{pad_l}" y="{pad_t}" width="{plot_w}" height="{plot_h}" rx="4" fill="{PANEL}" stroke="{GRID}"/>"#
    );
    let _ = writeln!(
        out,
        r#"<text x="{pad_l}" y="30" fill="{TEXT}" font-size="16" font-weight="700">{}</text>"#,
        escape_xml(title)
    );
    let _ = writeln!(
        out,
        r#"<text x="{pad_l}" y="50" fill="{MUTED}" font-size="11">{}</text>"#,
        escape_xml(subtitle)
    );

    let mut lx = w - pad_r;
    for (i, name) in series_names.iter().enumerate().rev() {
        let label_w = name.len() as f64 * 6.8 + 26.0;
        lx -= label_w;
        let color = COLORS[i % COLORS.len()];
        let _ = writeln!(
            out,
            r#"<line x1="{lx:.1}" y1="24" x2="{:.1}" y2="24" stroke="{color}" stroke-width="2.5"/>"#,
            lx + 12.0
        );
        let _ = writeln!(
            out,
            r#"<text x="{:.1}" y="28" fill="{TEXT}" font-size="11">{}</text>"#,
            lx + 16.0,
            escape_xml(name)
        );
    }

    if log_scale {
        let mut p = y_min_t.round() as i32;
        let end_p = y_max_t.round() as i32;
        while p <= end_p {
            let val = 10f64.powi(p);
            let y = map_y(val);
            let _ = writeln!(
                out,
                r#"<line x1="{pad_l}" y1="{y:.1}" x2="{:.1}" y2="{y:.1}" stroke="{GRID}" stroke-dasharray="3,3"/>"#,
                pad_l + plot_w
            );
            let label = if val >= 1_000_000.0 {
                format!("{:.0}M", val / 1_000_000.0)
            } else if val >= 1_000.0 {
                format!("{:.0}k", val / 1_000.0)
            } else {
                format!("{val:.0}")
            };
            let _ = writeln!(
                out,
                r#"<text x="{:.1}" y="{:.1}" text-anchor="end" fill="{MUTED}" font-size="10">{label}</text>"#,
                pad_l - 8.0,
                y + 3.5
            );
            p += 1;
        }
    } else {
        for step in 0..=4 {
            let val = y_max_t * (step as f64 / 4.0);
            let y = map_y(val);
            let _ = writeln!(
                out,
                r#"<line x1="{pad_l}" y1="{y:.1}" x2="{:.1}" y2="{y:.1}" stroke="{GRID}" stroke-dasharray="3,3"/>"#,
                pad_l + plot_w
            );
            let _ = writeln!(
                out,
                r#"<text x="{:.1}" y="{:.1}" text-anchor="end" fill="{MUTED}" font-size="10">{val:.0}</text>"#,
                pad_l - 8.0,
                y + 3.5
            );
        }
    }

    let _ = writeln!(
        out,
        r#"<text x="18" y="{:.1}" fill="{MUTED}" font-size="11" transform="rotate(-90 18 {:.1})" text-anchor="middle">{}</text>"#,
        pad_t + plot_h / 2.0,
        pad_t + plot_h / 2.0,
        escape_xml(y_unit)
    );

    for (i, lbl) in x_labels.iter().enumerate() {
        let x = map_x(i);
        let _ = writeln!(
            out,
            r#"<line x1="{x:.1}" y1="{pad_t}" x2="{x:.1}" y2="{:.1}" stroke="{GRID}" stroke-opacity="0.4"/>"#,
            pad_t + plot_h
        );
        let _ = writeln!(
            out,
            r#"<text x="{x:.1}" y="{:.1}" text-anchor="middle" fill="{TEXT}" font-size="10">{}</text>"#,
            pad_t + plot_h + 22.0,
            escape_xml(lbl)
        );
    }

    for (si, sv) in series_values.iter().enumerate() {
        let color = COLORS[si % COLORS.len()];
        let pts: Vec<String> = sv
            .iter()
            .enumerate()
            .map(|(i, &v)| format!("{:.1},{:.1}", map_x(i), map_y(v)))
            .collect();
        let _ = writeln!(
            out,
            r#"<polyline fill="none" stroke="{color}" stroke-width="2.5" points="{}"/>"#,
            pts.join(" ")
        );
        for (i, &v) in sv.iter().enumerate() {
            let x = map_x(i);
            let y = map_y(v);
            let _ = writeln!(
                out,
                r#"<circle cx="{x:.1}" cy="{y:.1}" r="4" fill="{color}" stroke="{BG}" stroke-width="1.5"/>"#
            );
            let lbl = if v >= 10_000.0 {
                format!("{:.0}k", v / 1_000.0)
            } else if v >= 100.0 {
                format!("{v:.0}")
            } else {
                format!("{v:.1}")
            };
            let _ = writeln!(
                out,
                r#"<text x="{x:.1}" y="{:.1}" text-anchor="middle" fill="{TEXT}" font-size="9">{lbl}</text>"#,
                (y - 9.0).max(pad_t + 10.0)
            );
        }
    }

    let _ = writeln!(out, "</svg>");
    out
}
