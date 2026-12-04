//! Exact sampled drawdown episodes, independent of plot downsampling.
use super::{ReportModel, SampleRange};
use rust_decimal::Decimal;

pub const EPISODE_PAGE_SIZE: usize = 25;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrawdownEpisode {
    pub peak: usize,
    pub trough: usize,
    pub recovery: Option<usize>,
    pub last: usize,
    /// Signed percentage from the running peak, as retained by ReportModel.
    pub trough_percent: Decimal,
}

impl DrawdownEpisode {
    pub fn range(self) -> SampleRange {
        SampleRange {
            first: self.peak,
            last: self.last,
        }
    }

    pub fn observed_intervals(self) -> usize {
        self.last - self.peak
    }

    pub fn underwater_samples(self) -> usize {
        self.observed_intervals() - usize::from(self.recovery.is_some())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EpisodeFilter {
    #[default]
    All,
    Recovered,
    Unrecovered,
}

#[derive(Debug, Clone)]
pub struct DrawdownEpisodes {
    model_id: String,
    episodes: Vec<DrawdownEpisode>,
    completed: usize,
    worst: Option<usize>,
    longest: Option<usize>,
    longest_completed: Option<usize>,
    underwater_samples: usize,
}

impl DrawdownEpisodes {
    pub fn build(model: &ReportModel) -> Self {
        Self::from_samples(
            model.id(),
            model.equity().iter().map(|row| row.1),
            model.drawdown(),
        )
    }

    fn from_samples(id: &str, equity: impl Iterator<Item = Decimal>, drawdown: &[Decimal]) -> Self {
        let mut result = Self {
            model_id: id.into(),
            episodes: Vec::new(),
            completed: 0,
            worst: None,
            longest: None,
            longest_completed: None,
            underwater_samples: 0,
        };
        let mut peak = None;
        let mut current: Option<DrawdownEpisode> = None;
        let mut trough_equity = Decimal::ZERO;
        for (index, (value, &percent)) in equity.zip(drawdown).enumerate() {
            if peak.is_none_or(|(_, high)| value >= high) {
                if let Some(mut episode) = current.take() {
                    episode.last = index;
                    episode.recovery = Some(index);
                    result.push(episode);
                }
                // Use the most recent equal high-water sample as anchor.
                peak = Some((index, value));
            } else {
                let (anchor, _) = peak.expect("peak before underwater sample");
                if current.is_none() {
                    trough_equity = value;
                }
                let episode = current.get_or_insert(DrawdownEpisode {
                    peak: anchor,
                    trough: index,
                    recovery: None,
                    last: index,
                    trough_percent: percent,
                });
                episode.last = index;
                // The ratio may round to an equal value even when the
                // exact equity is smaller. Use exact equity for the trough.
                // Every episode has the same strictly positive peak.
                if value < trough_equity {
                    trough_equity = value;
                    episode.trough = index;
                    episode.trough_percent = percent;
                }
            }
        }
        if let Some(episode) = current {
            result.push(episode);
        }
        result
    }

    fn push(&mut self, episode: DrawdownEpisode) {
        let index = self.episodes.len();
        if self
            .worst
            .is_none_or(|i| episode.trough_percent < self.episodes[i].trough_percent)
        {
            self.worst = Some(index);
        }
        if self
            .longest
            .is_none_or(|i| episode.observed_intervals() > self.episodes[i].observed_intervals())
        {
            self.longest = Some(index);
        }
        self.underwater_samples += episode.underwater_samples();
        if episode.recovery.is_some() {
            self.completed += 1;
            if self.longest_completed.is_none_or(|i| {
                episode.observed_intervals() > self.episodes[i].observed_intervals()
            }) {
                self.longest_completed = Some(index);
            }
        }
        self.episodes.push(episode);
    }

    pub fn matches(&self, model: &ReportModel) -> bool {
        self.model_id == model.id()
    }
    pub fn len(&self) -> usize {
        self.episodes.len()
    }
    pub fn is_empty(&self) -> bool {
        self.episodes.is_empty()
    }
    pub fn completed(&self) -> usize {
        self.completed
    }
    pub fn underwater_samples(&self) -> usize {
        self.underwater_samples
    }
    pub fn worst(&self) -> Option<&DrawdownEpisode> {
        self.worst.map(|i| &self.episodes[i])
    }
    pub fn longest(&self) -> Option<&DrawdownEpisode> {
        self.longest.map(|i| &self.episodes[i])
    }
    pub fn longest_completed(&self) -> Option<&DrawdownEpisode> {
        self.longest_completed.map(|i| &self.episodes[i])
    }
    pub fn unrecovered(&self) -> Option<&DrawdownEpisode> {
        self.episodes.last().filter(|e| e.recovery.is_none())
    }

    fn filtered(&self, filter: EpisodeFilter) -> &[DrawdownEpisode] {
        match filter {
            EpisodeFilter::All => &self.episodes,
            EpisodeFilter::Recovered => &self.episodes[..self.completed],
            EpisodeFilter::Unrecovered => &self.episodes[self.completed..],
        }
    }

    pub fn count(&self, filter: EpisodeFilter) -> usize {
        self.filtered(filter).len()
    }

    pub fn last_page(&self, filter: EpisodeFilter) -> usize {
        self.count(filter).saturating_sub(1) / EPISODE_PAGE_SIZE
    }

    pub fn page(&self, filter: EpisodeFilter, page: usize) -> &[DrawdownEpisode] {
        let rows = self.filtered(filter);
        let start = page.min(self.last_page(filter)) * EPISODE_PAGE_SIZE;
        &rows[start..(start + EPISODE_PAGE_SIZE).min(rows.len())]
    }

    /// Locate an episode by exact retained index, not by UTC timestamp.
    /// A shared recovery/peak boundary belongs to the later episode.
    pub fn containing(&self, sample: usize) -> Option<&DrawdownEpisode> {
        let end = self.episodes.partition_point(|e| e.peak <= sample);
        end.checked_sub(1)
            .and_then(|i| self.episodes.get(i))
            .filter(|e| sample <= e.last)
    }
}

/// UI returns an index-only navigation action. Both reports are already
/// aligned by the comparison guard; no timestamp lookup is necessary.
pub(super) fn show_episodes(
    ui: &mut egui::Ui,
    model: &ReportModel,
    episodes: &DrawdownEpisodes,
    filter: &mut EpisodeFilter,
    page: &mut usize,
    current_sample: usize,
) -> Option<(SampleRange, usize)> {
    if !episodes.matches(model) {
        ui.label("Episode selection unavailable for this receipt.");
        return None;
    }
    let mut action = None;
    ui.label("Sampled equity only; durations count adjacent retained sample intervals, not trading periods. Full report high-water marks are used regardless of plot range.");
    ui.label(format!(
        "{} episodes; {} recovered; {} unrecovered; {} underwater samples",
        episodes.len(),
        episodes.completed(),
        episodes.count(EpisodeFilter::Unrecovered),
        episodes.underwater_samples()
    ));
    if let Some(episode) = episodes.worst() {
        ui.horizontal(|ui| {
            ui.label(format!(
                "Worst displayed depth: {}%",
                episode.trough_percent
            ));
            if ui.button("Inspect worst trough").clicked() {
                action = Some((episode.range(), episode.trough));
            }
        });
    }
    if let Some(episode) = episodes.longest() {
        ui.horizontal(|ui| {
            ui.label(format!(
                "Longest observed span: {} intervals",
                episode.observed_intervals()
            ));
            if ui.button("Inspect longest span").clicked() {
                action = Some((episode.range(), episode.trough));
            }
        });
    }
    if let Some(episode) = episodes.longest_completed() {
        ui.label(format!(
            "Longest recovered span: {} intervals",
            episode.observed_intervals()
        ));
    }
    if let Some(episode) = episodes.unrecovered() {
        ui.horizontal(|ui| {
            ui.label("Final episode has no observed recovery.");
            if ui.button("Inspect unrecovered episode").clicked() {
                action = Some((episode.range(), episode.last));
            }
        });
    }
    if let Some(episode) = episodes.containing(current_sample) {
        ui.label(format!(
            "Exact inspector belongs to episode {}–{} (inclusive indices).",
            episode.peak, episode.last
        ));
    }
    ui.horizontal(|ui| {
        let previous = *filter;
        ui.selectable_value(filter, EpisodeFilter::All, "All episodes");
        ui.selectable_value(filter, EpisodeFilter::Recovered, "Recovered");
        ui.selectable_value(filter, EpisodeFilter::Unrecovered, "Unrecovered");
        if *filter != previous {
            *page = 0;
        }
    });
    let last_page = episodes.last_page(*filter);
    *page = (*page).min(last_page);
    ui.horizontal(|ui| {
        if ui
            .add_enabled(*page > 0, egui::Button::new("Previous episode page"))
            .clicked()
        {
            *page -= 1;
        }
        ui.label(format!("Page {} / {}", *page + 1, last_page + 1));
        if ui
            .add_enabled(*page < last_page, egui::Button::new("Next episode page"))
            .clicked()
        {
            *page += 1;
        }
    });
    if episodes.count(*filter) == 0 {
        ui.label("No episodes in this selection.");
        return action;
    }
    egui::ScrollArea::horizontal()
        .id_salt("drawdown-episode-scroll")
        .show(ui, |ui| {
            egui::Grid::new("drawdown-episode-table")
                .striped(true)
                .show(ui, |ui| {
                    for label in [
                        "Peak UTC / index",
                        "Trough UTC / index",
                        "Recovery or last UTC / index",
                        "Depth (%)",
                        "Intervals",
                        "Inspect",
                    ] {
                        ui.strong(label);
                    }
                    ui.end_row();
                    for episode in episodes.page(*filter, *page) {
                        ui.label(format!(
                            "{} / {}",
                            model.equity()[episode.peak].0,
                            episode.peak
                        ));
                        ui.label(format!(
                            "{} / {}",
                            model.equity()[episode.trough].0,
                            episode.trough
                        ));
                        ui.label(format!(
                            "{} {} / {}",
                            if episode.recovery.is_some() {
                                "Recovered"
                            } else {
                                "Unrecovered through"
                            },
                            model.equity()[episode.last].0,
                            episode.last
                        ));
                        ui.label(episode.trough_percent.to_string());
                        ui.label(episode.observed_intervals().to_string());
                        ui.horizontal(|ui| {
                            ui.push_id(episode.peak, |ui| {
                                if ui.button("Peak").clicked() {
                                    action = Some((episode.range(), episode.peak));
                                }
                                if ui.button("Trough").clicked() {
                                    action = Some((episode.range(), episode.trough));
                                }
                                if ui
                                    .button(if episode.recovery.is_some() {
                                        "Recovery"
                                    } else {
                                        "Last"
                                    })
                                    .clicked()
                                {
                                    action = Some((episode.range(), episode.last));
                                }
                            });
                        });
                        ui.end_row();
                    }
                });
        });
    action
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn series(values: &[Decimal]) -> DrawdownEpisodes {
        let mut high = values[0];
        let percentages: Vec<_> = values
            .iter()
            .map(|&value| {
                high = high.max(value);
                (value - high) / high * Decimal::ONE_HUNDRED
            })
            .collect();
        DrawdownEpisodes::from_samples("fixture", values.iter().copied(), &percentages)
    }

    #[test]
    fn latest_equal_peak_and_earliest_equal_trough_are_preserved() {
        let result = series(&[
            dec!(100),
            dec!(100),
            dec!(90),
            dec!(80),
            dec!(80),
            dec!(100),
            dec!(100),
        ]);
        assert_eq!(result.len(), 1);
        let episode = result.worst().unwrap();
        assert_eq!(
            *episode,
            DrawdownEpisode {
                peak: 1,
                trough: 3,
                recovery: Some(5),
                last: 5,
                trough_percent: dec!(-20)
            }
        );
        assert_eq!(episode.observed_intervals(), 4);
        assert_eq!(episode.underwater_samples(), 3);
        assert_eq!(result.underwater_samples(), 3);
        assert_eq!(result.longest(), Some(episode));
        assert_eq!(result.longest_completed(), Some(episode));
        assert!(result.unrecovered().is_none());
        assert_eq!(result.containing(0), None);
        assert_eq!(result.containing(5), Some(episode));
        assert_eq!(result.containing(6), None);
    }

    #[test]
    fn recovery_and_next_peak_can_share_the_same_index() {
        let result = series(&[
            dec!(100),
            dec!(90),
            dec!(100),
            dec!(80),
            dec!(110),
            dec!(100),
            dec!(101),
        ]);
        assert_eq!(result.completed(), 2);
        assert_eq!(result.len(), 3);
        assert_eq!(result.containing(2).unwrap().peak, 2);
        assert_eq!(result.containing(4).unwrap().peak, 4);
        assert_eq!(result.unrecovered().unwrap().last, 6);
        assert_eq!(result.worst().unwrap().trough, 3);
        assert_eq!(result.underwater_samples(), 4);
        assert_eq!(result.count(EpisodeFilter::Recovered), 2);
        assert_eq!(result.count(EpisodeFilter::Unrecovered), 1);
        assert_eq!(
            result.page(EpisodeFilter::Unrecovered, usize::MAX)[0].peak,
            4
        );
    }

    #[test]
    fn no_episode_does_not_invent_a_recovery_or_worst() {
        for values in [vec![dec!(100)], vec![dec!(100), dec!(100), dec!(120)]] {
            let result = series(&values);
            assert!(result.is_empty());
            assert_eq!(result.completed(), 0);
            assert_eq!(result.underwater_samples(), 0);
            assert!(result.worst().is_none());
            assert!(result.longest().is_none());
            assert!(result.longest_completed().is_none());
            assert!(result.unrecovered().is_none());
            for filter in [
                EpisodeFilter::All,
                EpisodeFilter::Recovered,
                EpisodeFilter::Unrecovered,
            ] {
                assert!(result.page(filter, usize::MAX).is_empty());
                assert_eq!(result.last_page(filter), 0);
            }
        }
    }

    #[test]
    fn negative_equity_is_not_silently_clipped() {
        let result = series(&[dec!(100), dec!(-10), dec!(0), dec!(20)]);
        let episode = result.unrecovered().unwrap();
        assert_eq!(episode.trough_percent, dec!(-110));
        assert_eq!(episode.trough, 1);
        assert_eq!(episode.underwater_samples(), 3);
        assert_eq!(result.longest_completed(), None);
    }

    #[test]
    fn exact_equity_selects_trough_when_displayed_percentages_tie() {
        let values = [dec!(100), dec!(90), dec!(89.999999999999999999999999999)];
        let result = DrawdownEpisodes::from_samples(
            "fixture",
            values.into_iter(),
            &[Decimal::ZERO, dec!(-10), dec!(-10)],
        );
        let episode = result.unrecovered().unwrap();
        assert_eq!(episode.trough, 2);
        assert_eq!(episode.trough_percent, dec!(-10));
    }

    #[test]
    fn earliest_equal_depth_and_duration_are_stable() {
        let result = series(&[dec!(100), dec!(90), dec!(100), dec!(90), dec!(100)]);
        assert_eq!(result.worst().unwrap().peak, 0);
        assert_eq!(result.longest().unwrap().peak, 0);
        assert_eq!(result.longest_completed().unwrap().peak, 0);
    }

    #[test]
    fn largest_supported_curve_pages_without_truncating_episodes() {
        let values: Vec<_> = (0..100_000)
            .map(|i| if i % 2 == 0 { dec!(100) } else { dec!(90) })
            .collect();
        let result = series(&values);
        assert_eq!(result.len(), 50_000);
        assert_eq!(result.completed(), 49_999);
        assert_eq!(result.underwater_samples(), 50_000);
        let mut index = 0;
        for page in 0..=result.last_page(EpisodeFilter::All) {
            let rows = result.page(EpisodeFilter::All, page);
            assert!(rows.len() <= EPISODE_PAGE_SIZE);
            for episode in rows {
                assert_eq!(episode.peak, index * 2);
                assert_eq!(episode.trough, index * 2 + 1);
                index += 1;
            }
        }
        assert_eq!(index, 50_000);
        assert_eq!(
            result.page(EpisodeFilter::All, usize::MAX),
            result.page(EpisodeFilter::All, 1999)
        );
        assert_eq!(result.unrecovered().unwrap().peak, 99_998);
        assert_eq!(result.containing(99_999), result.unrecovered());
        assert_eq!(result.containing(100_000), None);
    }
}
