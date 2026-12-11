.. py:currentmodule:: lsst.ts.vms.logger

.. _lsst.ts.vms.logger-version_history:

===============
Version History
===============

.. towncrier release notes start

v0.1.4 (2026-12-11)
===================

Bug Fixes
---------

- Delete empty data directories. (`SSW-3322 <https://rubinobs.atlassian.net//browse/SSW-3322>`_)


v0.1.3 (2026-12-09)
===================

New Features
------------

- Add --sync-only command line argument. (`SSW-3295 <https://rubinobs.atlassian.net//browse/SSW-3295>`_)


Bug Fixes
---------

- Drop %S from name template. (`SSW-3315 <https://rubinobs.atlassian.net//browse/SSW-3315>`_)


v0.1.2 (2026-11-30)
===================

Bug Fixes
---------

- Fix typo in --config-file argument that crashed vmslogger on startup, and remove create_bucket call before each S3 upload. (`SSW-3179 <https://rubinobs.atlassian.net//browse/SSW-3179>`_)


v0.1.1 (2026-11-24)
===================

Other Changes and Additions
---------------------------

- Fixed conda build.


v0.1.0 (2026-11-24)
===================

New Features
------------

- vmslogger and vms5plot scripts. (`SSW-3156 <https://rubinobs.atlassian.net//browse/SSW-3156>`_)
- S3 Synchronizer class - synchronizes files to AWS. (`SSW-3156 <https://rubinobs.atlassian.net//browse/SSW-3156>`_)
- --config-file option. (`SSW-3156 <https://rubinobs.atlassian.net//browse/SSW-3156>`_)
