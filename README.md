# sports_models

Automated Python prediction models for **7 sports**—**College Basketball**, **NBA**, **College Football**, **NFL**, **MLB**, **PGA Tour Golf**, and **ATP & WTA Tennis**—built entirely with free public data (no paid API keys) and published automatically to GitHub Pages.

**Live Predictions Hub:** [cbartok.github.io/models](https://cbartok.github.io/models/)
- [College Basketball (CBB)](https://cbartok.github.io/cbb/)
- [NBA Pro Basketball](https://cbartok.github.io/nba/)
- [College Football (CFB)](https://cbartok.github.io/cfb/)
- [NFL](https://cbartok.github.io/nfl/)
- [MLB](https://cbartok.github.io/mlb/)
- [Golf (PGA Tour)](https://cbartok.github.io/golf/)
- [Tennis (ATP & WTA)](https://cbartok.github.io/tennis/)

---

## Sports & Automation Overview

| Sport | Season | What It Predicts | Free Data Sources | Update Schedule (PT) |
| :--- | :--- | :--- | :--- | :--- |
| **College Basketball** | Nov–Apr | Point spreads & edge vs. Vegas lines | ESPN, KenPom, TeamRankings | Daily at **7:13 AM** |
| **NBA** | Oct–Jun | Point spreads & edge vs. Vegas lines | NBA.com stats (historical), ESPN (daily box-score sync, injuries, lineups, odds) | Daily (`cron-job.org`, pregame & pre-tip) |
| **College Football** | Aug–Jan | Point spreads across the upcoming 7-day slate | ESPN, BCFToys, TeamRankings | Daily at **7:17 AM** |
| **NFL** | Sep–Feb | Point spreads across the upcoming 7-day slate | nflverse, ESPN | Daily at **7:21 AM** |
| **MLB** | Mar–Oct | Win probability, expected runs, fair odds & +EV | MLB Stats API, Baseball Savant, ESPN | Every **30 min**, **7:00 AM–7:30 PM** |
| **Golf (PGA Tour)** | Jan–Nov | Tournament outright win odds & +EV | ESPN Golf API, PGATour.com | **Mon–Thu** mornings + **Sun** final (`cron-job.org`) |
| **Tennis (ATP & WTA)** | Jan–Nov | Singles win probability, fair odds & +EV | TML-Database, Sackmann Archive, ESPN | Daily at **7:25 AM** (`cron-job.org`, weekly rebuild) |

Each workflow updates a single `latest.json` file under `docs/data/`, which powers the live tables on [cbartok.github.io](https://cbartok.github.io/models/).

---

## How Each Model Works

### Spread Models — College Basketball, College Football & NFL
All three football and basketball spread models follow the same core playbook:
- **Multiple models voting together:** Instead of relying on a single formula, each sport combines four different machine-learning models whose weights are learned from past seasons.
- **No peeking ahead:** Models are trained strictly on past seasons and tested on future seasons so accuracy reflects real-world performance. Blowouts are capped during training so a 45-point win doesn't distort normal game predictions.
- **Early-season vs. mid-season handling:** Early in the year, CBB and CFB lean on dedicated early-season rating models (with CBB running a 50/50 blend of its PIT early-season and full models plus dynamic 3-year school HCA) before switching to full in-season team stats. NFL uses a continuous prior-blended `nflverse` team EPA/play + starting QB EPA model (with ESPN Out-QB replacement) from Week 1 onward.

### NBA Pro Basketball
Basketball games swing dramatically when a star sits out or a team plays on back-to-back nights, so the NBA model blends **player-level** and **team-level** signals:
- **Player impact & injuries:** Tracks every player's on-court value across all 240 team minutes, automatically redistributing usage when confirmed starters or key rotation players are ruled out.
- **Team efficiency & schedule spots:** Combines opponent-adjusted shooting, turnovers, rebounding, and free-throw rates with rest days, back-to-backs, altitude, and tighter playoff rotations.
- **Two-stage daily run:** Publishes an early projection with expected lineups and refreshes automatically right before tip-off once starting lineups and injury reports are official.

### MLB Baseball
Rather than treating teams as static averages, the MLB model builds every game from the actual daily matchup:
- **Lineups & platoon splits:** Evaluates the exact 9-man batting order using batted-ball quality, baserunning, and lefty/righty splits.
- **Starting pitching & bullpen fatigue:** Measures each starter's underlying run-prevention skill, checks recent workload, detects openers/bulk relievers, and accounts for how heavily each bullpen pitched over the previous two days.
- **Defense, ballparks & home field:** Adjusts for fielding, catcher framing, ballpark factors, and home-field advantage, then converts expected runs into win probabilities and fair moneylines.
- **Smart daily locking:** Runs once with projected lineups, upgrades automatically when both official lineups post, and locks pregame predictions and closing odds at first pitch.

### Golf (PGA Tour)
Golf requires projecting a 150-player field across 72 holes, not just a head-to-head matchup:
- **Field-strength adjusted skill:** Pulls round-by-round scores across the PGA Tour, DP World Tour, and Korn Ferry Tour, adjusting every round for how tough the course and field were that day.
- **Recent form vs. long-term talent:** Blends long-term baseline skill with short-term momentum so hot streaks matter without overreacting to one lucky weekend.
- **Course fit & win odds:** Matches each player's strengths (driving, approach, short game, putting) to the specific course, simulates 4-round win probabilities for the entire field, and compares them against live sportsbook odds.

### Tennis (ATP & WTA)
Tennis is modeled separately for the men's (ATP) and women's (WTA) tours using both match history and the math of tennis scoring:
- **Surface-aware ratings:** Tracks overall strength, surface-specific strength (Hard, Clay, Grass, and Indoor Hard on ATP), and margin of victory (winning `6-1 6-2` counts for more than sneaking by in three tiebreaks). Also includes Challenger and Qualifying matches so rising players aren't treated as unknowns.
- **Serve & return matchups:** Measures how well each player serves and returns relative to the quality of their opponents and the speed of the court, then calculates exact match win probabilities—automatically accounting for Best-of-3 vs. Best-of-5 Grand Slam formats.
- **Form slumps & context:** Accounts for recent court-time fatigue, long injury layoffs ("rust"), surface switches & second-serve double-fault slumps (WTA), and serve-volatility / extreme serve-yips detection (ATP & WTA).

---

## Quick Start

```bash
# College Basketball
cd "College Basketball" && pip install -r requirements.txt
python cbb_model_predictor.py --no-sheets
python cbb_model_builder.py

# NBA
cd NBA && pip install -r requirements.txt
python nba_daily_runner.py

# College Football
cd "College Football" && pip install -r requirements.txt
python cfb_model_predictor.py --no-sheets
python cfb_model_builder.py

# NFL
cd NFL && pip install -r requirements.txt
python nfl_model_predictor.py
python nfl_model_builder.py

# MLB
cd MLB && pip install -r requirements.txt
python mlb_daily_runner.py

# Golf (PGA Tour)
cd Golf && pip install -r requirements.txt
python golf_weekly_runner.py
python run_backtest.py

# Tennis (ATP & WTA)
cd Tennis && pip install -r requirements.txt
python tennis_model_builder.py
python tennis_daily_runner.py
python run_backtest.py
```

---

## Disclaimer

For informational and entertainment purposes only. All predictions are automated statistical model outputs—not betting advice, financial recommendations, or guarantees of any outcome.
