# dbt Data Staging Guidelines

The following considerations are all necssary phases of the "staging" process in dbt.
- Selecting tables and fields to stage
- Renaming fields
- Transforming timestamps
- Transforming values
- Testing with the dbt framework
- Documentation
- Addressing null values (or not addressing)

The guidelines below are an attempt to help prepare contributers on what to consider when they begin "staging" data.

### Selecting tables and fields to stage
Decisions on which tables and fields to "stage" should be determined by the issue being addressed. At times, table and field selections will be based upon downstream use, and at other times, part of building out our initial project structure. Guidelines:
- Seek clarity and ask questions via the issue being worked on.
- Explore data to help determine which tables are needed ([Redash](https://bi.odl.mit.edu/queries?order=-created_at&page=1&page_size=20) is a great tool for exploring tables).
- PII (Personally Identifying Information): _we want to ask ourselves internally, are these data worth risking PII exposure?_ If concerned, ask for clarifications.

### Renaming fields
Naming conventions, and any related ambiguity, should be addressed in the discussion of the issue being worked on.

_A discussion post will be created for whether we can establish our own version of [Emily Riederer's "field names as contracts"](https://emilyriederer.netlify.app/post/column-name-contracts/), using `<type>_<entity>_<column_name/details>`_.

### Transforming timestamps
All timestamp fields should be converted to [ISO8601](https://en.wikipedia.org/wiki/ISO_8601). For example, 2022-09-26T18:51:23Z.

### Transforming values
In some situations, we may want to tranform field values to specific types or to more human interpretable formats. Examples might include:
- Writing "CASE" logic to combine multiple boolean fields into a signle "string" field. Chapter 10 of the [Informed Company](https://learning.oreilly.com/library/view/the-informed-company/9781119748007/c10.xhtml#head-2-1) details some of these types of cases.
- Ints, floats, strings to their proper format where needed. We can likely leverage the dbt testing framework to help with this (as oppossed to making it a manual transformation).

### Testing with dbt
dbt has a [testing framework](https://docs.getdbt.com/docs/building-a-dbt-project/tests) that includes four
out of the box tests: `uniqueness`, `not_null`, `accepted_values`, and `relationships`. Guidelines:
- Include testing where appropriate, espcially in cases where staged fields play an important role in intermediate and mart layers.

### Documentation
Raw tables, staging models, and staging fields can all be documented directly in the `.yml` files maintained in directories containing our model `.sql`. Guidelines:
- All staging models should be documented in `.yml` files maintained in the corresponding model directories.
- Fields should be documented. If you are unable to determine the meaning of a field, seek clarity in the issue discussion or through other channels.

### Declaring PII on sources
A source column that holds personal data gets a PII tag in its `.yml` entry, declared from what the application's model says the field holds (e.g. the Django model's field, or the `.. pii:` annotation on an Open edX model):

```yaml
    - name: email
      description: str, email address of the user
      config:
        meta:
          openmetadata:
            tags:
            - PII.Sensitive
```

Use `PII.Sensitive` for a value that identifies a person on its own (a name, email address, username, user id, street address, phone number, IP address) and for financial data such as income. Use `PII.NonSensitive` for a value that identifies a person only in combination with others (gender, birth year or date, city, state, country, postal code, employer, job title, education). These are the same lines the glossary's `open-learning.identifiability` terms draw, so a dimensional column with a direct-identifier term is `PII.Sensitive` and one with an indirect-identifier term is `PII.NonSensitive`.

Declare it once, on the source. `ol-dbt pii sync` carries each tag to every downstream column that keeps the value (a rename, `lower()`, `coalesce`, `max_by`), but not to one that keeps only a property of it (a comparison, a count, a hash), and writes them to OpenMetadata daily. `ol-dbt pii report --manifest <production manifest> --catalog <its catalog.json>` prints what each column resolves to and where it came from. A tag declared on a model column overrides what lineage gives it, and the report lists each such override.

A model read back through a source (e.g. `source('dimensional', 'dim_user')`) passes its tags on to the source's readers, so the source needs no tags of its own. A tag declared on such a source only fills columns the model leaves untagged, and one that differs from the model's is reported as a conflict. When the model is built by another dbt target, as with the StarRocks b2b views reading the dimensional tables the Trino build makes, pass that build's artifacts as well: `ol-dbt pii report --manifest <StarRocks manifest> --without-catalog --compiled-only --upstream-manifest <Trino manifest> --upstream-catalog <its catalog.json>`. The StarRocks build uploads no catalog and compiles only the b2b views, which is what `--without-catalog` and `--compiled-only` account for. The daily sync tags the views in OpenMetadata the same way, with `--service StarRocks --database default_catalog`.

A JSON payload that mixes personal and other data (a tracking log's `context`, a payment receipt's `data`) is the exception. Declaring the payload would tag every field extracted from it, amounts and course ids included, so leave it undeclared and declare each personal field on the model that extracts it (e.g. the user id each tracking-log staging model extracts from `context`, `receipt_payer_email` on `int__mitxpro__ecommerce_receipt`). A masked card number (only its last four digits) is `PII.NonSensitive`.

### Addressing Null Values (or not addressing)
For fields that are not transformed, please leave null values in place. When we transform the values of fields (e.g., converting multiple booleans to categorical values), we should account for null values. _We will have future discussions on this topic._

# Addendum
#### What is the Staging Layer
dbt guidelines recommend a three layer project organization for new dbt projects:
1. Staging: intial connection to data source, where we clean, rename, and transform fields. Leads to reusable data models.
2. Intermediate: more complex transformations that typically bring data together (i.e., joins).
3. Marts: customer facing data organized to meet specific business use cases.

Our project contains a "zero" layer that we call `raw`, which is an s3 bucket where we sync all relevant data from our front end apps, open edX instances, and other sources. Choosing to bring in data to the "staging" layer is the initial step that turns data into reusable models within a collaborative project structure.
