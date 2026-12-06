//! Paired measurement of the engines of one head-to-head group.
//!
//! Every arm of a group is timed in the same rounds: one sample per arm per
//! round, with the order of the arms rotating from round to round. A stretch
//! of load on the host then lands on every engine of the rounds it overlaps,
//! not on whichever arm happened to be running, and divides out of the ratio
//! of two arms measured in the same round. The group reports, per arm, the
//! median time per operation and the median of its per-round ratio to its
//! baseline arm, each with a distribution-free 95% confidence interval.

use std::time::Duration;

/// Times `iters` runs of an arm's workload and returns the time they took.
/// Untimed setup a run needs (a fresh directory, an open engine) happens
/// inside, outside the clock.
pub type Routine<'a> = Box<dyn FnMut(u64) -> Duration + 'a>;

/// What the last run of an arm's routine measured besides its time, by name,
/// in the order the arm reports them.
pub type Metrics<'a> = Box<dyn FnMut() -> Vec<(&'static str, f64)> + 'a>;

/// One engine or configuration of a group.
pub struct Arm<'a> {
    pub label: &'static str,
    pub routine: Routine<'a>,
    pub metrics: Option<Metrics<'a>>,
}

impl<'a> Arm<'a> {
    pub fn new(label: &'static str, routine: impl FnMut(u64) -> Duration + 'a) -> Self {
        Self {
            label,
            routine: Box::new(routine),
            metrics: None,
        }
    }

    /// Reads `metrics` after every timed sample of this arm; the result
    /// reports the median of each over the rounds.
    pub fn with_metrics(mut self, metrics: impl FnMut() -> Vec<(&'static str, f64)> + 'a) -> Self {
        self.metrics = Some(Box::new(metrics));
        self
    }
}

/// How long a group is measured.
#[derive(Clone, Copy, Debug)]
pub struct Settings {
    /// Time each arm runs untimed before the rounds start, and from which its
    /// iterations per sample are sized. Wall time, setup included.
    pub warm_up: Duration,
    /// Shortest sample, in wall time: an arm runs as many iterations per
    /// sample as fit, at least one.
    pub sample_target: Duration,
    /// Wall time the rounds of one group and key count aim to take, setup
    /// included.
    pub budget: Duration,
    /// Rounds run however long they take.
    pub min_rounds: usize,
    /// Rounds not exceeded, however cheap the arms, unless the floor rounded
    /// up to a multiple of the arm count passes it.
    pub max_rounds: usize,
}

/// A median with its 95% confidence interval.
#[derive(Clone, Copy, Debug)]
pub struct Estimate {
    pub median: f64,
    pub lower: f64,
    pub upper: f64,
}

/// What one arm of one group and key count measured.
#[derive(Debug)]
pub struct ArmResult {
    pub group: String,
    pub label: &'static str,
    pub n: u64,
    pub rounds: usize,
    /// Nanoseconds per operation of the routine (a key it reads, an open).
    pub ns_per_op: Estimate,
    /// The arm [`Self::vs_baseline`] is taken against.
    pub baseline: Option<&'static str>,
    /// This arm's time over its baseline arm's in the same round; `None` for
    /// a baseline itself and for an arm whose baseline is not in the group.
    pub vs_baseline: Option<Estimate>,
    /// Each metric the arm reports besides its time, over the rounds.
    pub metrics: Vec<(&'static str, Estimate)>,
}

/// Runs the arms of `group` at key count `n` in paired rounds and returns one
/// result per arm, in the order given, timed per operation, `ops` of them an
/// iteration of a routine. `baseline_of` names, for an arm's label, the arm
/// its ratio is taken against.
///
/// # Panics
///
/// If `ops` is zero or `arms` is empty.
pub fn run(
    group: &str,
    n: u64,
    ops: u64,
    baseline_of: &dyn Fn(&str) -> &'static str,
    mut arms: Vec<Arm<'_>>,
    settings: &Settings,
) -> Vec<ArmResult> {
    assert!(ops > 0, "{group}: a routine covers at least one operation");
    assert!(!arms.is_empty(), "{group}: a group has at least one arm");

    // Untimed warm-up, which also measures what one iteration of each arm
    // costs. The cost is the whole call, not only the part the routine times:
    // an arm that copies a starting state and syncs the host before every
    // timed write spends most of its wall time outside the clock, and a run
    // sized by the timed part alone would take many times its budget. A
    // routine whose timed part exceeds the call (a fixed report) is costed
    // by what it reports.
    let per_iter: Vec<Duration> = arms
        .iter_mut()
        .map(|arm| {
            let (mut spent, mut iters) = (Duration::ZERO, 0_u32);
            while iters == 0 || spent < settings.warm_up {
                let start = std::time::Instant::now();
                let timed = (arm.routine)(1);
                spent += start.elapsed().max(timed);
                iters += 1;
            }
            spent / iters
        })
        .collect();

    // Iterations per sample: enough to fill the sample target, at least one.
    // An iteration costs at least a nanosecond, so a sample target of seconds
    // asks for well under `u32::MAX` of them.
    let iters: Vec<u32> = per_iter
        .iter()
        .map(|t| {
            let k = settings
                .sample_target
                .as_nanos()
                .div_ceil(t.as_nanos().max(1));
            u32::try_from(k)
                .expect("iterations per sample fit u32")
                .max(1)
        })
        .collect();
    // At least one nanosecond, by the same bound.
    let round_cost: u128 = per_iter
        .iter()
        .zip(&iters)
        .map(|(t, &k)| t.as_nanos().max(1) * u128::from(k))
        .sum();
    let fit = usize::try_from(settings.budget.as_nanos() / round_cost)
        .unwrap_or(usize::MAX)
        .clamp(settings.min_rounds, settings.max_rounds);
    // A multiple of the arm count, so the rotation gives every arm every
    // position equally often: up to the next multiple, or down to the one
    // below when the next would pass the ceiling and the one below still
    // reaches the floor.
    let k = arms.len();
    let up = fit.div_ceil(k) * k;
    let down = fit / k * k;
    let rounds = if up > settings.max_rounds && down >= settings.min_rounds {
        down
    } else {
        up
    };

    // samples[arm][round], nanoseconds per operation: `ops` of them an
    // iteration, a few hundred thousand at most, exact in f64 through u32.
    let ops = f64::from(u32::try_from(ops).expect("an iteration's operations fit u32"));
    let mut samples = vec![Vec::with_capacity(rounds); arms.len()];
    // metric_samples[arm]: each metric's values over the rounds, in the order
    // the arm first named them.
    let mut metric_samples: Vec<Vec<(&'static str, Vec<f64>)>> = vec![Vec::new(); arms.len()];
    for round in 0..rounds {
        for i in 0..arms.len() {
            let a = (round + i) % arms.len();
            let elapsed = (arms[a].routine)(u64::from(iters[a]));
            samples[a].push(elapsed.as_secs_f64() * 1e9 / (f64::from(iters[a]) * ops));
            if let Some(metrics) = arms[a].metrics.as_mut() {
                for (name, value) in metrics() {
                    match metric_samples[a].iter_mut().find(|(seen, _)| *seen == name) {
                        Some((_, values)) => values.push(value),
                        None => metric_samples[a].push((name, vec![value])),
                    }
                }
            }
        }
    }

    arms.iter()
        .zip(metric_samples)
        .enumerate()
        .map(|(a, (arm, metric_samples))| {
            let baseline = baseline_of(arm.label);
            let base = arms
                .iter()
                .position(|other| other.label == baseline)
                .filter(|&b| b != a);
            let vs_baseline = base.map(|b| {
                let ratios: Vec<f64> = samples[a]
                    .iter()
                    .zip(&samples[b])
                    .map(|(x, y)| x / y)
                    .collect();
                estimate(ratios)
            });
            let result = ArmResult {
                group: group.to_owned(),
                label: arm.label,
                n,
                rounds,
                ns_per_op: estimate(samples[a].clone()),
                baseline: base.map(|_| baseline),
                vs_baseline,
                metrics: metric_samples
                    .into_iter()
                    .map(|(name, values)| (name, estimate(values)))
                    .collect(),
            };
            report(&result);
            result
        })
        .collect()
}

/// One line per arm on stderr, so the job log shows what the page will.
fn report(r: &ArmResult) {
    let ratio = r
        .vs_baseline
        .zip(r.baseline)
        .map_or(String::new(), |(e, baseline)| {
            format!(
                "  x{:.3} [{:.3} .. {:.3}] vs {baseline}",
                e.median, e.lower, e.upper
            )
        });
    eprintln!(
        "{}/{}/{}: {:.1} ns/op [{:.1} .. {:.1}], {} rounds{ratio}",
        r.group, r.label, r.n, r.ns_per_op.median, r.ns_per_op.lower, r.ns_per_op.upper, r.rounds,
    );
    for (name, e) in &r.metrics {
        eprintln!(
            "{}/{}/{}: {name} {:.3} [{:.3} .. {:.3}]",
            r.group, r.label, r.n, e.median, e.lower, e.upper
        );
    }
}

/// The median of `values` and a distribution-free 95% confidence interval for
/// it: the order statistics whose ranks a Binomial(m, 1/2) count puts the true
/// median between with at least 95% probability. With fewer than six values no
/// pair of ranks reaches 95%, and the interval is the whole range.
pub fn estimate(mut values: Vec<f64>) -> Estimate {
    values.sort_by(f64::total_cmp);
    let m = values.len();
    let median = if m % 2 == 1 {
        values[m / 2]
    } else {
        (values[m / 2 - 1] + values[m / 2]) / 2.0
    };
    // Largest rank l (1-based) with P(X <= l - 1) <= 2.5%, X ~ Binomial(m, 1/2):
    // the interval [x_(l), x_(m + 1 - l)] then covers the median with at least
    // 95% probability.
    // The values are a group's rounds, a few dozen: they fit i32 and u32, and
    // are exact in f64.
    let count = |x: usize| f64::from(u32::try_from(x).expect("a round count fits u32"));
    let mut pmf = 0.5_f64.powi(i32::try_from(m).expect("a round count fits i32"));
    let mut cdf = 0.0;
    let mut l = 1;
    for k in 0..m {
        // cdf = P(X <= k); within the bound, rank k + 1 qualifies.
        cdf += pmf;
        if cdf > 0.025 {
            break;
        }
        l = k + 1;
        pmf *= count(m - k) / count(k + 1);
    }
    let l = l.min(m.div_ceil(2));
    Estimate {
        median,
        lower: values[l - 1],
        upper: values[m - l],
    }
}
