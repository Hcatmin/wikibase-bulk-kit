# Wikibase Bulk Kit

A declarative framework and modular for importing legacy CSV data into **Wikibase**. It allows for defining an initial schema (properties and items (e.g., classes)) and mapping data from a CSV into Wikibase through configurable project, schema, and mapping specifications. Efficient updates are supported for bulk upload via a [patched version of RaiseWikibase](https://github.com/ankaph/RaiseWikibase).

> **Note:** This tool is in development. We strongly recommend to work
> on an offline back-up of your Wikibase instance and to exercise caution
> when working with such instances in production.

## Requirements

- Python 3.12+
- Poetry
- Access to a Wikibase instance

## Linux Installation

### 1. Clone this repository

```bash
git clone <url-del-repositorio>
cd wikibase-bulk-kit
```

### 2. Install Poetry (if not already installed)

```bash
curl -sSL https://install.python-poetry.org | python3 -
```

### 3. Install dependencies

```bash
poetry install
```

### 4. Configure environment

Create an `.env` file in the root of the project with the following variables:

```env
# Wikibase configuration (required)
wikibase_url=http://localhost:8181
mediawiki_api_url=http://localhost:8181/w/api.php
sparql_endpoint_url=http://localhost:8282/proxy/wdqs/bigdata/namespace/wdq/sparql

# Wikibase credentials (required)
wikibase_username=Admin
wikibase_password=your_password

# Wikibase's MySQL configuration (optional)
mysql_host=localhost
mysql_port=3306
mysql_database=my_wiki
mysql_user=wikiuser
mysql_password=sqlpass
```

> **Note:** The MySQL configuration is optional. By default, the tool tries to
> these variables by accessing directly the Docker container of Wikibase.

## Available commands

Verify that the installation was successful:

```bash
poetry shell
wbk --help
```

### `schema` - Synchronise schema

Synchronise properties and items defined in a YAML file to Wikibase.

```bash
wbk schema -p <ruta-al-schema.yml>
```

**Example:**

```bash
wbk schema -p configs/schema.yml
```

### `mapping` - Process CSV mappings

Process CSV mappings and create/update items in Wikibase according to the data and mappings.

```bash
wbk mapping -p <ruta-al-mapping.yml>
```

**Example:**

```bash
wbk mapping -p configs/datasets.yml
```

### `indexing` - Create indexing tables.

Create Wikbase indexes needed for efficient search.

```bash
wbk indexing
```
> Requires access to the Wikibase container.

### `links` - Update tables with links

Update tables with links in Wikibase.

```bash
wbk links
```
> Requires access to the Wikibase container.

## Configuraciones de ejemplo

### Schema (`configs/schema.yml`)

Defines the based properties and items that form the vocabulary needed to represent the target data in Wikibase:

```yaml
namespace: "Chile Educational System"
language: "en"

properties:
  - 
    label: "in region"
    description: "Indicates the region to which the item belongs"
    datatype: "wikibase-item"
    aliases: ["in administrative region", "in region of Chile"]

  - 
    label: "in commune"
    description: "Indicates the commune (comuna) to which the item belongs"
    datatype: "wikibase-item"
    aliases: ["in municipality", "in district"]

items:
  - 
    label: "commune"
    description: "Local administrative division of Chile"
    aliases: ["municipality", "district"]
    statements:
      - 
        label: "instance of"
        value: "class"
        datatype: "wikibase-item"
```

**Types of data supported for properties:**
- `wikibase-item` - Reference to another Wikibase item
- `quantity` - Numeric value
- `time` - Data/time
- `globe-coordinate` - Geographic coordinates
- `string` - Text

### Data mapping (`configs/datasets.yml`)

Defines how to map CSV data into Wikibase items and statements:

```yaml
name: "Chilean Schools Mapping"
description: "Mapping configuration for Chilean educational establishments"
language: "en"

encoding: "utf-8"
delimiter: ";"
decimal_separator: ","

csv_files:
  - file_path: "data/directorio_2024_lite.csv"
    update_action: "replace_all"
    mappings:
      - item:
          label: "{NOM_RBD}"
          snak:
            property: "numerical identifer (RBD - rol base de datos)"
            value: "{RBD}"
        description: "College {RBD} of the commune {NOM_COM_RBD}"
        statements:
          - property: "instance of"
            value:
              label: "college"
          - property: "commune"
            value: 
              label: "{NOM_COM_RBD}" # maps to existing item, if present
```

**Features of the mappings:**
- Use placeholders like `{COLUMN}` to reference values from the CSV
- Qualifiers in statements are supported
- Different reconciliation strategies: `replace_all`, `append_or_replace`
- Reconcile items via `snak`s (properties with unique values to identify entities)

## Project structure

```
wikibase-bulk-kit/
├── wbk/                    # Main code
│   ├── cli.py              # Command-line-interfact
│   ├── config/             # Configuration and settings
│   ├── mapping/            # CSV mapping processor
│   ├── schema/             # Schema processor
│   └── backend/            # Integration with Wikibase
├── configs/                # Specifications and configurations
│   ├── schema.yml          # Schema specification
│   └── datasets.yml        # CSV mapping specification
├── data/                   # Folder with CSV data
└── RaiseWikibase/          # External library used for bulk loading
```

## Typical workflow

1. **Define the schema** in `configs/schema.yml` with base properties and items (classes)
2. **Synchronise the schema** with `wbk schema -p configs/schema.yml`
3. **Define the mapping** in a YAML that references the CSV files
4. **Process the mapping** with `wbk mapping -p configs/datasets.yml`
5. **Construct indexes and links** with `wbk indexing` and `wbk links`
