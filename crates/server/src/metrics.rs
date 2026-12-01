//! Fixed-bucket histogram that renders as a Prometheus histogram.

pub struct Histogram {
    bounds: Vec<f64>,
    counts: Vec<u64>,
    sum: f64,
    count: u64,
}

impl Histogram {
    pub fn new() -> Self {
        // 50µs .. ~3.2s, doubling.
        let bounds: Vec<f64> = (0..17).map(|i| 0.000_05 * 2f64.powi(i)).collect();
        let n = bounds.len();
        Histogram { bounds, counts: vec![0; n + 1], sum: 0.0, count: 0 }
    }

    pub fn observe(&mut self, v: f64) {
        let i = self.bounds.iter().position(|b| v <= *b).unwrap_or(self.bounds.len());
        self.counts[i] += 1;
        self.sum += v;
        self.count += 1;
    }

    pub fn prometheus(&self, name: &str, help: &str, node: u64) -> String {
        let mut s = format!("# HELP raftkv_{name} {help}\n# TYPE raftkv_{name} histogram\n");
        let mut cum = 0;
        for (i, b) in self.bounds.iter().enumerate() {
            cum += self.counts[i];
            s.push_str(&format!("raftkv_{name}_bucket{{node=\"{node}\",le=\"{b}\"}} {cum}\n"));
        }
        s.push_str(&format!("raftkv_{name}_bucket{{node=\"{node}\",le=\"+Inf\"}} {}\n", self.count));
        s.push_str(&format!("raftkv_{name}_sum{{node=\"{node}\"}} {}\n", self.sum));
        s.push_str(&format!("raftkv_{name}_count{{node=\"{node}\"}} {}\n", self.count));
        s
    }
}
