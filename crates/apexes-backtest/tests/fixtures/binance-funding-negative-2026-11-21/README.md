# Binance USDⓈ-M negative funding fixture

This fixture retains the exact raw Binance USDⓈ-M Futures public REST responses for BTCUSDT at the 2026-11-21 00:00 UTC funding boundary. The selection manifest records request URLs, per-response UTC retrieval windows, byte lengths and SHA-256 digests.

The historical funding response contains a Regular negative rate of -0.00006069 and a mark price of 58,917.67699275. Its reported fundingTime is two milliseconds after the scheduled eight-hour boundary. The independent one-minute mark-price candle opens at the scheduled boundary; the reported settlement mark is checked to lie within that candle's low/high range rather than requiring equality with the candle open.

The test independently verifies signed linear funding cash: a negative rate credits a long and debits a short. The historical endpoint has no distinct final-rate publication timestamp, so the fixture models availability at the scheduled settlement boundary only and makes no pre-boundary availability claim.
