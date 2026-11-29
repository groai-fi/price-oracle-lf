import { defineRailway, image, project, service } from "railway/iac";
// This repository manages only its own resources in the environment. Other
// repositories export their own partial name.
// See https://docs.railway.com/infrastructure-as-code#multi-repo-projects
export const partial = "Price-Orace-LF-Cron";
export default defineRailway(() => {
  const PriceOraceLFCron = service("Price-Orace-LF-Cron", {
    source: image("ghcr.io/groai-fi/price-oracle-lf:latest"),
    start: "python main.py",
    replicas: { "asia-southeast1-eqsg3a": 1 },
    deploy: {
      cronSchedule: "0 */8 * * *",
      restartPolicyType: "NEVER",
      limitOverride: { containers: { cpu: 2, memoryBytes: 2000000000 } },
    },
    networking: { privateNetworkEndpoint: "generous-prosperity" },
  });

  const PriceOracleUSDMCron = service("Price-Oracle-USDM-Cron", {
    source: image("ghcr.io/groai-fi/price-oracle-lf:latest"),
    start: "python main_usdm.py",
    replicas: { "asia-southeast1-eqsg3a": 1 },
    deploy: {
      cronSchedule: "0 */8 * * *",
      restartPolicyType: "NEVER",
      limitOverride: { containers: { cpu: 2, memoryBytes: 2000000000 } },
    },
  });

  return project("Datastore.Shared", {
    variables: { managed: false },
    resources: [PriceOraceLFCron, PriceOracleUSDMCron],
  });
});
