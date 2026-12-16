# Confluent Platform – Oracle XStream connector license sizer

A reusable, browser-based sizing aid for sales teams, solution engineers and customers assessing a **Confluent Platform self-managed Oracle XStream CDC Source connector** deployment.

**[Open the interactive Oracle XStream Licensing Calculator](https://maniselvanse.github.io/Confluent-Oracle-Xstream-CDC-Source-Connector/CP-oracle-xstream-licensing-calculator/)**

The calculator is intended to create a consistent first-pass estimate from the Oracle source database inventory. It translates the entered physical CPU core counts and Oracle processor core factors into processor-license quantities, applies the configured connector-license unit, and presents an estimate by environment tier and CPU platform.

> **Important licensing notice:** This is a planning aid, not a quote, contract interpretation or licensing determination. The default unit of 16 processor licenses per connector license and the pooling behavior are assumptions that must be validated against the customer's current Confluent agreement, applicable metric definitions and current Confluent price book before any commercial commitment. Do not represent the output as an approved quote.

## What the tool provides

- Estimated Confluent connector-license quantities, shown by tier and CPU platform and as a total.
- A connector deployment count, based on one connector per in-scope Oracle database in the deployment model assumed by this tool.
- A per-database `database.processor.licenses` configuration reference.
- Grouped or pooled calculations, with the default being separate groups for each tier and CPU platform.
- A configurable processor-license unit, including a custom value.
- Worked example inputs for Exadata X10, IBM AIX and mixed x86 / IBM Z environments.
- A copyable sizing summary for a customer discussion or internal review.

## Quick start

1. **Open the [interactive calculator](https://maniselvanse.github.io/Confluent-Oracle-Xstream-CDC-Source-Connector/CP-oracle-xstream-licensing-calculator/).** This GitHub Pages link runs the application in your browser. The GitHub source-code page is for viewing the HTML source only.
2. Click **Add database** for each Oracle source database in the agreed CDC scope.
3. Enter a recognizable database or source name.
4. Select the environment tier: **Prod**, **Non-Prod** or **Dev**.
5. Select the CPU platform that matches the server's processor family.
6. Enter the **physical core count**. Do not enter logical processors, vCPUs or hardware threads unless the applicable licensing guidance explicitly defines those as the measured unit.
7. Review the selected core factor and the processor-license count. For an unsupported or exceptional processor model, use **Custom factor** only after validating the factor with the appropriate Oracle licensing reference.
8. Confirm the connector-license unit and grouping mode with the deal team / Confluent licensing contact. The standard unit defaults to 16 processor licenses.
9. Review the summary, warnings, total connector-license estimate and per-connector configuration reference.
10. Use **Copy summary** to capture the result for an internal sizing record. Validate all assumptions before sharing externally or using the estimate in a quote.

The live calculator loads the Exadata X10 example when opened. Use **Clear all** before entering a new customer environment.

## Required customer inputs

Collect and validate these details before relying on a sizing result:

| Input | What to collect | Validation notes |
|---|---|---|
| Source inventory | Every Oracle database expected to be captured by the XStream connector | Include production and relevant non-production sources; avoid counting the same source twice. |
| Environment tier | Prod, Non-Prod or Dev | Apply the customer's agreed tier classification and commercial treatment. |
| Server / CPU model | Exact processor family and model for each source host | Needed to select the correct Oracle processor core factor. |
| Physical core count | Physical cores for the relevant host or licensed processor scope | Confirm the measurement boundary with the licensing team. Do not substitute threads for cores. |
| CDC scope | Whether the database is included in the proposed connector deployment | Mark excluded sources out of scope. |
| License unit | Applicable processor-license quantity per Confluent connector license | Default is 16 in this calculator; verify current commercial entitlement and SKU rules. |
| Pooling / aggregation | Whether quantities may be aggregated across CPU platforms within a tier | Do not assume pooling is contractually permitted. |

## Calculation model

The calculator applies the following arithmetic:

```text
processor licenses for a database = physical cores × Oracle core factor

group processor-license total =
    sum of processor licenses for in-scope databases in the group

connector licenses for a group =
    round up(group processor-license total ÷ connector-license unit)
```

The default connector-license unit is **16 processor licenses**. It is editable in the calculator and should be treated as a commercial assumption until confirmed.

### Grouping behavior

By default, the calculator groups in-scope databases by **tier + CPU platform**. For example, Prod/x86 and Non-Prod/x86 are separate groups, and Prod/x86 and Prod/IBM Z are separate groups.

Each group is rounded up independently. Tiers are never pooled together.

The **Group by CPU platform within each tier** checkbox can be cleared to pool CPU platforms within a tier. Use this alternative only after confirming that the customer's agreement and Confluent licensing guidance permit the aggregation. The calculator does not determine contractual pooling rights.

### Per-connector configuration reference

The output table shows a rounded-up processor-license value for each database as the suggested `database.processor.licenses` reference used by this sizing model. Confirm the exact property semantics, supported configuration and expected value with the connector documentation / release in use before deployment. Do not infer that this property value is the same thing as the total license quantity purchased.

### Connector count versus license count

The calculator reports these separately:

- **Connectors to deploy:** the number of in-scope databases with a valid physical core count. This tool assumes one connector per database.
- **Connector licenses:** the rounded-up estimate calculated at the configured group level.

They are not interchangeable. The assumed deployment model is one task and one XStream outbound server per database; confirm whether this matches the target architecture and supported connector deployment for the customer.

## Core-factor reference in this calculator

The tool includes these representative factors in its platform selector:

| Core factor | Example platform families shown |
|---:|---|
| 0.25 | Ampere; SPARC T3 / UltraSPARC T1 |
| 0.5 | AMD EPYC; Intel Xeon; SPARC T4+ / listed M-series |
| 0.75 | SPARC64 VI/VII; listed UltraSPARC / PA-RISC; IBM POWER5+ or earlier |
| 1.0 | IBM POWER6–10 (AIX); IBM Z; other listed multicore platforms |

These are the calculator's embedded reference values, not a substitute for checking the exact processor model against the applicable Oracle Processor Core Factor Table and the customer's Oracle licensing context. The table represented in the tool is labelled as updated **January 28, 2026**. Revalidate it before customer use. Edge cases and unsupported models should not be forced into a convenient category; use a validated custom factor or seek licensing guidance.

## Worked examples included in the UI

The examples are illustrative calculations using the defaults embedded in this tool. They are not customer quotes or a statement of contractual entitlement.

| Example | Inputs | Default grouped result |
|---|---|---|
| Exadata X10 | Prod: two x86 databases × 13 cores; Non-Prod: two x86 databases × 9 cores | 1 Prod license + 1 Non-Prod license = 2 connector licenses; 4 connectors |
| AIX | One Prod IBM POWER database with 30 physical cores and factor 1.0 | 30 processor licenses ÷ 16, rounded up = 2 connector licenses; 1 connector |
| Mixed x86 + IBM Z | Prod: 40 x86 cores and 10 IBM Z cores; Non-Prod: 18 x86 cores | Grouped: Prod x86 = 2, Prod IBM Z = 1, Non-Prod x86 = 1; 4 connector licenses total |

The mixed-platform example may produce a different result when platform pooling is selected. That is a calculation scenario only; commercial permission to pool must be confirmed separately.

## How sales and solution teams should use this artifact

1. **Discovery:** use the required-input table to gather a complete and deduplicated inventory.
2. **Technical validation:** confirm physical core counts, processor model, Oracle core factor, source scope and the proposed one-connector-per-database design with the customer DBA / infrastructure team.
3. **Sizing:** enter the source inventory and review the grouped calculations, warnings and per-connector values.
4. **Licensing validation:** have the appropriate Confluent licensing / deal desk contact confirm the metric, unit, tier treatment, grouping or pooling rules, and price-book applicability.
5. **Customer communication:** share the assumptions and the validated estimate together. Retain the input inventory and calculator output with the opportunity notes.
6. **Revisit:** rerun the calculator when source inventory, CPU platform, physical cores, tiers, scope or commercial assumptions change.

## Assumptions and exclusions

- The calculator uses physical cores multiplied by the embedded Oracle core factor to calculate processor-license quantities.
- The default connector-license unit is 16 processor licenses. This is an editable assumption and is not guaranteed to match every contract, SKU, region, agreement or future price-book revision.
- The default grouping is by tier and CPU platform. Pooling across platforms within a tier is optional in the UI and must be contractually validated.
- Connector count is based on one connector per in-scope database. The calculator does not size connector worker capacity, Kafka Connect infrastructure, throughput, Oracle Streams Pool, redo retention, outbound server memory or high availability.
- It does not calculate Oracle Database, Oracle GoldenGate or other Oracle-side licensing.
- It does not calculate commercial price, discount, taxes, support costs or total contract value.
- It does not validate processor model details, Oracle license entitlement, Confluent contract terms or deployment supportability automatically.
- An in-scope database with a missing or invalid core count is excluded from the totals and flagged in the UI. Resolve all warnings before using the estimate.
- Per-database `database.processor.licenses` output is rounded up by database in this model. Confirm this matches the connector version and licensing instructions in use.

## Maintenance

- `index.html` is a self-contained single-page application. There is no build step and no backend service.
- Platform labels and embedded core factors are in the `PLATFORMS` array in the script.
- The default connector-license unit is `UNIT_PL = 16`.
- The tier list is `TIERS`.
- Keep the README, calculator labels, examples and calculation assumptions in sync whenever the model is changed.
- Re-test the worked examples and grouped / pooled modes after any change.
- Owner / maintainer: [ManiselvanSE](https://github.com/ManiselvanSE).

## Hosting with GitHub Pages

The interactive application is published at:

**[Launch Oracle XStream Licensing Calculator](https://maniselvanse.github.io/Confluent-Oracle-Xstream-CDC-Source-Connector/CP-oracle-xstream-licensing-calculator/)**

To view or edit the HTML source, use [index.html on GitHub](https://github.com/ManiselvanSE/Confluent-Oracle-Xstream-CDC-Source-Connector/blob/main/CP-oracle-xstream-licensing-calculator/index.html). The GitHub source-code page does not execute the application.

The site is deployed from the repository's `main` branch using GitHub Pages. GitHub Pages sites are public by default; do not put confidential customer data, hostnames, license keys or internal commercial information into the repository or published page.

## Disclaimer

Use this tool to support a sizing conversation, not as the sole basis for a licensing decision. The customer-specific result must be reviewed and approved through the applicable Confluent licensing and commercial process before any quote, order, contract commitment or external assurance is made.
