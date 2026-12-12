# Azure + Databricks setup (with Claude Code)

You can do every step below by asking Claude Code in this folder, e.g.
*"Follow docs/AZURE_SETUP.md step 3 and explain each command before running it."*
Claude Code runs the `az` and `databricks` CLIs on your machine; you approve each command.

## 0. Tools on your laptop
- Azure CLI (`az`), Databricks CLI (v0.2xx+, the new Go-based one), Node.js (for the Azure MCP server)
- Python 3.11/3.12 + Java 17 (only for running tests locally)
- Claude Code, started from this repo folder

No admin rights? One conda env covers Python, Java, git and the Azure CLI:
```bash
conda create -y -n fuel -c conda-forge --override-channels python=3.11 openjdk=17 git
conda activate fuel
pip install -r requirements-dev.txt azure-cli
```
The Databricks CLI is a single binary from github.com/databricks/cli/releases (put it on your PATH).

## 1. Sign in
```bash
az login
az account show            # check you're on the right subscription
```
The repo's `.mcp.json` also registers the **Azure MCP server**, which gives Claude Code
direct Azure tools using the same `az login`. On first start Claude Code asks whether to
trust it. The CLI alone is enough if you prefer not to use it.

## 2. Protect your credit first ⚠️
```bash
# Ask Claude Code: "create a monthly budget alert of $20 on my subscription that emails me"
```
Do this before creating anything else.

## 3. Create resources (region: Australia East)
| Resource | Name suggestion | Notes |
|---|---|---|
| Resource group | `rg-fuel-qld` | |
| Storage account (ADLS Gen2, hierarchical namespace ON) | `stfuelqld<random>` | holds the lakehouse |
| Access Connector for Azure Databricks | `ac-fuel-qld` | managed identity for Unity Catalog |
| Azure Databricks workspace (**Premium** tier) | `dbw-fuel-qld` | Premium is needed for Unity Catalog |

Give the Access Connector the **Storage Blob Data Contributor** role on the storage account.

## 4. Connect the Databricks CLI
```bash
databricks auth login --host https://adb-XXXX.azuredatabricks.net
```
Put the same host in `databricks.yml`.

## 5. Unity Catalog objects (once, in a SQL editor or notebook)
```sql
CREATE STORAGE CREDENTIAL IF NOT EXISTS fuel_cred ...;  -- via UI: Catalog > External data > Credentials (use the Access Connector)
CREATE EXTERNAL LOCATION IF NOT EXISTS fuel_loc
  URL 'abfss://lakehouse@stfuelqldXXXX.dfs.core.windows.net/' WITH (STORAGE CREDENTIAL fuel_cred);
CREATE CATALOG IF NOT EXISTS fuel_qld
  MANAGED LOCATION 'abfss://lakehouse@stfuelqldXXXX.dfs.core.windows.net/fuel_qld';
```
(If your workspace already has a default catalog with managed storage, you can just
`CREATE CATALOG fuel_qld` and skip the credential and location.)

## 6. First run (small and cheap)
```bash
pytest -q
databricks bundle validate
databricks bundle deploy -t dev
# run notebook 01 once by hand with max_files=3, check the data, then:
databricks bundle run fuel_pipeline -t dev
```

## 7. When you stop for the day
- Check that no all-purpose cluster is running (auto-terminate at ≤ 15 min).
- Keep the job schedule **PAUSED** until the project is finished.

## Zero-cost alternative
If your Azure credit runs low, the same code runs on **Databricks Free Edition**
(serverless only). Keep Azure for the final screenshots and resume wording.
