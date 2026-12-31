# GNM documentation

The README is the starting point for understanding the dashboard. This index separates current guides from the records of how the project was built and tested.

## Guides and release evidence

| If you want to see… | Start here |
| --- | --- |
| How the project grew from a Python script to a live dashboard | [Development journey](DEVELOPMENT_JOURNEY.md) |
| How the data, map, and comparisons work | [Technical walkthrough](TECHNICAL_WALKTHROUGH.md) |
| How to run and test the project yourself | [Local setup](LOCAL_DEVELOPMENT.md) |
| Request parameters and response shapes | [API reference](API_REFERENCE.md) |
| Azure setup, roles, monitoring, backups, and recovery | [Deployment guide](DEPLOYMENT.md) |
| What was verified at each release | [v1.1](V1.1_VALIDATION.md) · [v1.2 production](V1.2_PRODUCTION_VALIDATION.md) · [v1.3 local](V1.3_VALIDATION.md) · [v1.3 Linux](V1.3_LINUX_VALIDATION.md) · [v1.3 production](V1.3_PRODUCTION_VALIDATION.md) · [v1.4](V1.4_VALIDATION.md#production-rollout) · [v1.5.0](V1.5_VALIDATION.md#production-rollout) · [v1.5.1](V1.5.1_VALIDATION.md#production-rollout) · [v1.5.2](V1.5.2_VALIDATION.md#production-rollout) · [v1.5.3](V1.5.3_VALIDATION.md#production-rollout) · [v2.0](V2_VALIDATION.md) |
| v2.0 design & measurement notes | [GKG context](V2_GKG.md) · [Short windows & shared reporting](V2_SIGNALS.md) · [Story timeline & guards](V2_STORIES.md) · [Phase 3 research plan](V2_PHASE3.md) · [v2.0 ideas](V2.0_OPPORTUNITIES.md) · [Data pilots](V2_DATA_PILOTS.md) |
| How I investigated source quality and headlines | [News relevance audit](NEWS_RELEVANCE_AUDIT.md) · [Feed research](V1.3_FEED_RESEARCH.md) · [Related coverage](V1.3_RELATED_FOLLOWUP.md) |
| Production health and security maintenance | [December 2 audit](2026-12-02_PRODUCTION_HEALTH_AUDIT.md) · [Security and maintenance](SECURITY.md) |


## Additional historical records

These documents preserve measurements and decisions from earlier releases. They are not current operating instructions.

- [v1.2 quality checks](V1.2_QUALITY_VALIDATION.md) · [v1.2 local validation](V1.2_VALIDATION.md)
- [v1.3 production preflight](2026-12-03_V1.3_PRODUCTION_PREFLIGHT.md) · [Security validation](V1.3_SECURITY_VALIDATION.md) · [Advisory inventory](V1.3_ADVISORY_INVENTORY.md) · [Cloudflare review](V1.3_CLOUDFLARE_REVIEW.md)

When a release changes the application, update the living guides that describe the affected behavior. Keep dated measurements with their original release and distinguish local tests from production checks.
