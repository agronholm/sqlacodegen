Version history
===============

**UNRELEASED**

- Fixed the ``noconstraints`` option keeping foreign keys, which made the generated
  module fail with ``NameError: name 'ForeignKey' is not defined`` or
  ``NoForeignKeysError``. Tables with foreign keys are now generated without them and
  without relationships, in alphabetical instead of dependency order
  (`#521 <https://github.com/agronholm/sqlacodegen/pull/521>`_; PR by @Mikeyp170,
  revised by @sheinbergon)
- Fixed the ``declarative`` and ``dataclasses`` generators giving a module that raises
  ``MappedAnnotationError`` on import when a table has a column of a type that SQLAlchemy
  does not recognize (``NullType``), such as ``point`` on PostgreSQL or a column without
  a type on SQLite. The base class now has a ``type_annotation_map`` for such columns
  (`#525 <https://github.com/agronholm/sqlacodegen/pull/525>`_; PR by @FounderByAI)

**5.0.2**

- Fixed enum types and tables with a hyphen, a space or a leading digit in their name
  giving an enum class name that raised ``SyntaxError``
  (`#518 <https://github.com/agronholm/sqlacodegen/pull/518>`_; PR by @M-Colley)
- Fixed a model class getting the same name as a generated enum class and replacing it,
  which could make the generated module fail with ``TypeError`` on import. The enum
  class now gets an ``Enum`` suffix
  (`#512 <https://github.com/agronholm/sqlacodegen/issues/512>`_; PR by @harshajv7981,
  revised by @sheinbergon)
- Fixed tables of the default schema being generated twice, with and without their
  schema, when ``--schemas`` lists the default schema and another schema that has a
  foreign key to it, such as ``--schemas public,shop`` on PostgreSQL. The default schema
  is then reflected without its name, so its tables are generated without a schema
  (`#426 <https://github.com/agronholm/sqlacodegen/issues/426>`_; PR by
  @jayhemnani9910)
- Fixed partial indexes making the generated module fail with ``SyntaxError`` on SQLite,
  and single-column indexes with a default name losing their options, such as
  ``postgresql_where`` or ``postgresql_using``. A partial unique index was then generated
  as ``unique=True``, for all rows
  (`#515 <https://github.com/agronholm/sqlacodegen/pull/515>`_; PR by @DaniilPak)
- Fixed SQL text changing between the database and the generated models. A colon before a
  word, as in the default ``'{"a":true}'``, became a bind parameter that ``create_all``
  replaced with ``NULL``, and a percent sign in a ``CHECK`` constraint was doubled on
  PostgreSQL and MySQL
  (`#514 <https://github.com/agronholm/sqlacodegen/pull/514>`_; PR by @draarivpatel-ui,
  revised by @sheinbergon)
- Fixed two regressions of 5.0.1: an index with a sorted column, such as ``DESC``, lost
  the quotes around a column name that only the database reserves, such as ``window`` on
  PostgreSQL, and code generation took several times longer for tables with many integer
  columns. Also fixed more names that replaced what they were named like: an enum class
  named like an import in the tables generator, such as ``Table``, a model or enum class
  named ``Base``, and a class or column attribute named ``Column`` or ``Optional``
  (`#520 <https://github.com/agronholm/sqlacodegen/pull/520>`_; PR by @sheinbergon)

**5.0.1**

- Added ``passive_deletes=True`` and a delete cascade to the parent side of generated
  one-to-many and one-to-one relationships whose foreign key uses ``ON DELETE CASCADE``,
  so that deleting the parent deletes its children instead of setting their foreign keys
  to ``NULL``. If the foreign key is ``NOT NULL``, the cascade is
  ``'all, delete-orphan'`` (``cascade_delete=True`` with the ``sqlmodels`` generator), so
  that a child removed from its parent is deleted as well; otherwise it is
  ``'all, delete'``
  (`#387 <https://github.com/agronholm/sqlacodegen/issues/387>`_; PR by @draarivpatel-ui,
  revised by @sheinbergon)
- Fixed integer and numeric primary keys that the database reports as not
  autoincrementing being rendered without ``autoincrement=False``. SQLAlchemy then
  assumed that they autoincrement, which made inserts with an explicit key fail on SQL
  Server. On PostgreSQL, a key assigned by a trigger is no longer fetched after an
  insert unless ``server_default=FetchedValue()`` is added to its column by hand
  (`#69 <https://github.com/agronholm/sqlacodegen/issues/69>`_; PR by @sheinbergon)
- Fixed Python enum classes ignoring the schema, which gave a column the values of a
  column or enum type of the same name in another schema. Named enum types share a class
  only if their values are equal
  (`#503 <https://github.com/agronholm/sqlacodegen/issues/503>`_; PR by @M-Colley)
- Fixed PostgreSQL ``SERIAL`` columns outside of the primary key losing their sequence,
  so that inserts from the generated model sent ``NULL``. They are now rendered with a
  ``Sequence``
  (`#504 <https://github.com/agronholm/sqlacodegen/issues/504>`_; PR by @M-Colley)
- Fixed indexes on SQL expressions (such as ``lower(email)``) being rendered without
  those expressions, which made ``create_all`` fail or silently dropped the expression
  part, and index columns losing their sort order (such as ``created DESC``). Both are
  now rendered as ``text()`` arguments of the ``Index``
  (`#493 <https://github.com/agronholm/sqlacodegen/pull/493>`_; PR by @jayhemnani9910,
  revised by @sheinbergon)
- Fixed the ``sqlmodels`` generator rendering joined table inheritance, which SQLModel
  does not map: the child table was missing from ``SQLModel.metadata`` and its model
  could not be queried. Such tables are now separate models with a one-to-one
  relationship
  (`#509 <https://github.com/agronholm/sqlacodegen/issues/509>`_; PR by @M-Colley)
- Fixed indexes that were reflected without any columns or expressions (such as MySQL
  functional indexes) being rendered as an ``Index`` that made ``create_all`` fail. They
  are now skipped with a warning
  (`#507 <https://github.com/agronholm/sqlacodegen/issues/507>`_; PR by @sheinbergon)
- Fixed duplicate member names in generated enum classes, which made the generated module
  fail with ``TypeError`` on import. If values differ only in case, the members of that
  enum keep the case of the values. Other clashes get additional underscores
  (`#502 <https://github.com/agronholm/sqlacodegen/pull/502>`_; PR by @draarivpatel-ui)
- Fixed a column named like a module used in the type annotations of its class
  (``uuid``, ``datetime``, ``decimal``) shadowing that module, which made the generated
  declarative, dataclass and SQLModel models fail at import with ``AttributeError``; the
  attribute is now renamed
  (`#331 <https://github.com/agronholm/sqlacodegen/issues/331>`_; PR by @jayhemnani9910,
  revised by @sheinbergon)

**5.0.0**

- Dropped support for Python 3.10 and added support for Python 3.15
- Printed informational dependency messages to ``stderr`` instead of ``stdout``
  to prevent corrupting generated model code when stdout is redirected
  (`#451 <https://github.com/agronholm/sqlacodegen/issues/451>`_; PR by @Rajan-vish)
- **BACKWARD INCOMPATIBLE** The SQLModel generator no longer emits ``t_<tablename>``
  ``Table`` variables for many-to-many association tables that have a primary key, and
  their relationships no longer pass ``secondary`` via ``sa_relationship_kwargs``.
  Code importing those variables will break when models are regenerated. Use the
  ``nolinktables`` option to keep the previous output.
- Added SQLAlchemy 2.1 support
  (`#489 <https://github.com/agronholm/sqlacodegen/pull/489>`_; PR by @Claire-ovo,
  reworked by @sheinbergon)
- Added support for many-to-many link models in the SQLModel generator: association
  tables with a primary key are now rendered as ``SQLModel`` classes and referenced via
  ``Relationship(link_model=...)``
  (`#405 <https://github.com/agronholm/sqlacodegen/issues/405>`_; PR by @sheinbergon)
- Fixed ``remote_side`` in a self-referential relationship pointing at the primary key
  when the foreign key targets other columns (such as a ``UNIQUE`` constraint), which
  made mapper configuration fail with ``ArgumentError``
  (`#484 <https://github.com/agronholm/sqlacodegen/issues/484>`_; PR by @NixBiks)
- Fixed a column named ``registry`` being rendered as-is, which made SQLAlchemy warn
  that the attribute should be left reserved for the declarative class registry; it is
  now renamed to ``registry_`` the same way a ``metadata`` column already was
- Fixed many-to-many link tables leaking onto same-named tables in other schemas, which
  generated invalid relationships and made mapper configuration fail with
  ``NoForeignKeysError``

**4.0.4**

- Added autoincrement to primary key columns to prevent missing field errors.
  (`#473 <https://github.com/agronholm/sqlacodegen/issues/473>`_; PR by @jtmonroe)
- Preserve dialect-specific ``ARRAY`` types (e.g. ``postgresql.ARRAY``) instead
  of adapting them to the generic ``sqlalchemy.ARRAY``. The generic type does
  not implement operators like ``.contains()``, so adapting silently broke
  PostgreSQL array queries on generated models.
  (`#441 <https://github.com/agronholm/sqlacodegen/issues/441>`_)

**4.0.3**

- Improved rendering of ``Identity`` server defaults by explicitly rendering
  non-default parameters; ``Decimal`` values (as returned by some databases) are
  now cast to ``int`` (PR by @NotCarlosSerrano)

**4.0.2**

- Fixed rendering of inherited keyword arguments for dialect-specific types that use
  ``**kwargs`` in their initializers (such as MySQL ``CHAR`` with ``collation``) while
  preserving existing ``*args`` rendering behavior (PR by @hyoj0942)
- Fixed missing metadata argument when rendering plain tables with the SQLModel
- Added support for self-referential tables in the SQLModel generator (PR by @sheinbergon)
- Fixed empty dialect kwargs (e.g. ``postgresql_include=[]``) being included in
  rendered indexes, tables, and columns (PR by @sheinbergon)

**4.0.1**

- Fix enum column definitions to explicitly include schema and name if reflected
  via SQLAlchemy's Metadata (pr by @sheinbergon)

**4.0.0**

- **BACKWARD INCOMPATIBLE** API changes (for those who customize code generation by
  subclassing the existing generators):

  * Added new optional keyword argument, ``explicit_foreign_keys`` to
    ``DeclarativeGenerator``, to force foreign keys to be rendered as
    ``ClassName.attribute_name`` string references
  * Removed the ``render_relationship_args()`` method from the SQLModel generator
  * Added two new methods for customizing relationship rendering in
    ``DeclarativeGenerator``:

    * ``render_relationship_annotation()``: returns the appropriate type annotation
      (without the ``Mapped`` wrapper) for the relationship
    * ``render_relationship_arguments()``: returns a dictionary of keyword arguments to
      ``sqlalchemy.orm.relationship()``

**4.0.0rc3**

- **BACKWARD INCOMPATIBLE** Relationship names changed when multiple FKs or junction tables
  connect to the same target table. Regenerating models will break existing code.
- Added support for generating Python enum classes for ``ARRAY(Enum(...))`` columns
  (e.g., PostgreSQL ``ARRAY(ENUM)``). Supports named/unnamed enums, shared enums across
  columns, and multi-dimensional arrays. Respects ``--options nonativeenums``.
  (PR by @sheinbergon)
- Improved relationship naming: one-to-many uses FK column names (e.g.,
  ``simple_items_parent_container``), many-to-many uses junction table names (e.g.,
  ``students_enrollments``). Use ``--options nofknames`` to revert to old behavior. (PR by @sheinbergon)
- Fixed ``Index`` kwargs (e.g. ``mysql_length``) being ignored during code generation
  (PR by @luliangce)
- Fixed the SQLModel generator not adding the ``foreign_keys`` parameters when
  generating multiple relationships between the same two tables

**4.0.0rc2**

- Add ``values_callable`` lambda to generated native enums column definitions.
  This allows for proper enum value insertion when working with ORM models (PR by @sheinbergon)

**4.0.0rc1**

- **BACKWARD INCOMPATIBLE** ``TablesGenerator.render_column_type()`` was changed to
  receive the ``Column`` object instead of the column type object as its sole argument
- Added Python enum generation for native database ENUM types (e.g., PostgreSQL / MySQL ENUM).
  Retained synthetic Python enum generation from CHECK constraints with
  IN clauses (e.g., ``column IN ('val1', 'val2', ...)``). Use ``--options nonativeenums`` to
  disable enum generation for native database enums. Use ``--options nosyntheticenums`` to
  disable enum generation for synthetic database enums (VARCHAR columns with check constraints).
  (PR by @sheinbergon)

**3.2.0**

- Dropped support for Python 3.9
- Fix Postgres ``DOMAIN`` adaptation regression introduced in SQLAlchemy 2.0.42 (PR by @sheinbergon)
- Support disabling special naming logic for single column many-to-one and one-to-one relationships
  (PR by @Henkhogan, revised by @sheinbergon)
- Add ``include_dialect_options`` option to render ``Table`` and ``Column``
  dialect-specific kwargs and ``info`` in generated code. (PR by @jaogoy)
- Add ``keep_dialect_types`` option to preserve dialect-specific column types instead of
  adapting to generic SQLAlchemy types. (PR by @jaogoy)

**3.1.1**

- Fallback ``NotImplemented`` errors encountered when accessing ``python_type`` for
  non-native types to ``typing.Any``
  (PR by @sheinbergon, based on work by @danplischke)

**3.1.0**

- Type annotations for ARRAY column attributes now include the Python type of
  the array elements
- Added support for specifying engine arguments via ``--engine-arg``
  (PR by @LajosCseppento)
- Fixed incorrect package name used in ``importlib.metadata.version`` for
  ``sqlalchemy-citext``, resolving ``PackageNotFoundError`` (PR by @oaimtiaz)
- Prevent double pluralization (PR by @dkratzert)
- Fixes DOMAIN extending JSON/JSONB data types (PR by @sheinbergon)
- Temporarily restrict SQLAlchemy version to 2.0.41 (PR by @sheinbergon)
- Fixes ``add_import`` behavior when adding imports from sqlalchemy and overall better
  alignment of import behavior(s) across generators
- Fixes ``nullable`` column behavior for non-null columns for both
  ``sqlmodels`` and ``declarative`` generators (PR by @sheinbergon)

**3.0.0**

- Dropped support for Python 3.8
- Changed nullable relationships to include ``Optional`` in their type annotations
- Fixed SQLModel code generation
- Fixed two rendering issues in ``ENUM`` columns when a non-default schema is used: an
  unwarranted positional argument and missing the ``schema`` argument
- Fixed ``AttributeError`` when metadata contains user defined column types
- Fixed ``AssertionError`` when metadata contains a column type that is a type decorator
  with an all-uppercase name
- Fixed MySQL ``DOUBLE`` column types being rendered with the wrong arguments

**3.0.0rc5**

- Fixed pgvector support not working

**3.0.0rc4**

- Dropped support for Python 3.7
- Dropped support for SQLAlchemy 1.x
- Added support for the ``pgvector`` extension (with help from KellyRousselHoomano)

**3.0.0rc3**

- Added support for SQLAlchemy 2 (PR by rbuffat with help from mhauru)
- Renamed ``--option`` to ``--options`` and made its values delimited by commas
- Restored CIText and GeoAlchemy2 support (PR by stavvy-rotte)

**3.0.0rc2**

- Added support for generating SQLModel classes (PR by Andrii Khirilov)
- Fixed code generation when a single-column index is unique or does not match the
  dialect's naming convention (PR by Leonardus Chen)
- Fixed another problem where sequence schemas were not properly separated from the
  sequence name
- Fixed invalid generated primary/secondaryjoin expressions in self-referential
  many-to-many relationships by using lambdas instead of strings
- Fixed ``AttributeError`` when the declarative generator encounters a table name
  already in singular form when ``--option use_inflect`` is enabled
- Increased minimum SQLAlchemy version to 1.4.36 to address issues with ``ForeignKey``
  and indexes, and to eliminate the PostgreSQL UUID column type annotation hack

**3.0.0rc1**

- Migrated all packaging/testing configuration to ``pyproject.toml``
- Fixed unwarranted ``ForeignKey`` declarations appearing in column attributes when
  there are named, single column foreign key constraints (PR by Leonardus Chen)
. Fixed ``KeyError`` when rendering an index without any columns
- Fixed improper handling of schema prefixes in sequence names in server defaults
- Fixed identically named tables from different schemas resulting in invalid generated
  code
- Fixed imports caused by ``server_default`` conflicting with class attribute names
- Worked around PostgreSQL UUID columns getting ``Any`` as the type annotation

**3.0.0b3**

- Dropped support for Python < 3.7
- Dropped support for SQLAlchemy 1.3
- Added a ``__main__`` module which can be used as an alternate entry point to the CLI
- Added detection for sequence use in column defaults on PostgreSQL
- Fixed ``sqlalchemy.exc.InvalidRequestError`` when encountering a column named
  "metadata" (regression from 2.0)
- Fixed missing ``MetaData`` import with ``DeclarativeGenerator`` when only plain tables
  are generated
- Fixed invalid data classes being generated due to some relationships having been
  rendered without a default value
- Improved translation of column names into column attributes where the column name has
  whitespace at the beginning or end
- Modified constraint and index rendering to add them explicitly instead of using
  shortcuts like ``unique=True``, ``index=True`` or ``primary=True`` when the constraint
  or index has a name that does not match the default naming convention

**3.0.0b2**

- Fixed ``IDENTITY`` columns not rendering properly when they are part of the primary
  key

**3.0.0b1**

**NOTE**: Both the API and the command line interface have been refactored in a
backwards incompatible fashion. Notably several command line options have been moved to
specific generators and are no longer visible from ``sqlacodegen --help``. Their
replacement are documented in the README.

- Dropped support for Python < 3.6
- Added support for Python 3.10
- Added support for SQLAlchemy 1.4
- Added support for bidirectional relationships (use ``--option nobidi``) to disable
- Added support for multiple schemas via ``--schemas``
- Added support for ``IDENTITY`` columns
- Disabled inflection during table/relationship name generation by default
  (use ``--option use_inflect`` to re-enable)
- Refactored the old ``CodeGenerator`` class into separate generator classes, selectable
  via ``--generator``
- Refactored several command line options into generator specific options:

  - ``--noindexes`` → ``--option noindexes``
  - ``--noconstraints`` → ``--option noconstraints``
  - ``--nocomments`` → ``--option nocomments``
  - ``--nojoined`` → ``--option nojoined`` (``declarative`` and ``dataclass`` generators
    only)
  - ``--noinflect`` → (now the default; use ``--option use_inflect`` instead)
    (``declarative`` and ``dataclass`` generators only)
- Fixed missing import for ``JSONB`` ``astext_type`` argument
- Fixed generated column or relationship names colliding with imports or each other
- Fixed ``CompileError`` when encountering server defaults that contain colons (``:``)

**2.3.0**

- Added support for rendering computed columns
- Fixed ``--nocomments`` not taking effect (fix proposed by AzuresYang)
- Fixed handling of MySQL ``SET`` column types (and possibly others as well)

**2.2.0**

- Added support for rendering table comments (PR by David Hirschfeld)
- Fixed bad identifier names being generated for plain tables (PR by softwarepk)

**2.1.0**

- Dropped support for Python 3.4
- Dropped support for SQLAlchemy 0.8
- Added support for Python 3.7 and 3.8
- Added support for SQLAlchemy 1.3
- Added support for column comments (requires SQLAlchemy 1.2+; based on PR by koalas8)
- Fixed crash on unknown column types (``NullType``)

**2.0.1**

- Don't adapt dialect specific column types if they need special constructor arguments
  (thanks Nicholas Martin for the PR)

**2.0.0**

- Refactored code for better reuse
- Dropped support for Python 2.6, 3.2 and 3.3
- Dropped support for SQLAlchemy < 0.8
- Worked around a bug regarding Enum on SQLAlchemy 1.2+ (``name`` was missing)
- Added support for Geoalchemy2
- Fixed invalid class names being generated (fixes #60; PR by Dan O'Huiginn)
- Fixed array item types not being adapted or imported
  (fixes #46; thanks to Martin Glauer and Shawn Koschik for help)
- Fixed attribute name of columns named ``metadata`` in mapped classes (fixes #62)
- Fixed rendered column types being changed from the original (fixes #11)
- Fixed server defaults which contain double quotes (fixes #7, #17, #28, #33, #36)
- Fixed ``secondary=`` not taking into account the association table's schema name
  (fixes #30)
- Sort models by foreign key dependencies instead of schema and name (fixes #15, #16)

**1.1.6**

- Fixed compatibility with SQLAlchemy 1.0
- Added an option to only generate tables

**1.1.5**

- Fixed potential assignment of columns or relationships into invalid attribute names
  (fixes #10)
- Fixed unique=True missing from unique Index declarations
- Fixed several issues with server defaults
- Fixed potential assignment of columns or relationships into invalid attribute names
- Allowed pascal case for tables already using it
- Switched from Mercurial to Git

**1.1.4**

- Fixed compatibility with SQLAlchemy 0.9.0

**1.1.3**

- Fixed compatibility with SQLAlchemy 0.8.3+
- Migrated tests from nose to pytest

**1.1.2**

- Fixed non-default schema name not being present in __table_args__ (fixes #2)
- Fixed self referential foreign key causing column type to not be rendered
- Fixed missing "deferrable" and "initially" keyword arguments in ForeignKey constructs
- Fixed foreign key and check constraint handling with alternate schemas (fixes #3)

**1.1.1**

- Fixed TypeError when inflect could not determine the singular name of a table for a
  many-to-1 relationship
- Fixed _IntegerType, _StringType etc. being rendered instead of proper types on MySQL

**1.1.0**

- Added automatic detection of joined-table inheritance
- Fixed missing class name prefix in primary/secondary joins in relationships
- Instead of wildcard imports, generate explicit imports dynamically (fixes #1)
- Use the inflect library to produce better guesses for table to class name conversion
- Automatically detect Boolean columns based on CheckConstraints
- Skip redundant CheckConstraints for Enum and Boolean columns

**1.0.0**

- Initial release
