# StreamCast access and final submission check

Checked 22 December 2026. [Contents](README.md) · [Machine-readable audit](evidence/access-audit.json)

## 1. Repository access

Anonymous GitHub REST requests returned HTTP 200 without an Authorization header or credential helper. The repository reports `private: false` and `visibility: public`.

| Target | Observed result | Required follow-up |
| --- | --- | --- |
| [Repository home](https://github.com/Shanthos-12/capstone-project-CS5998) | Public, but default branch is `code-only`. Its checked tree lacks replay/workflow/reproduction modules. | Submit the explicit `main` link, or change the default branch through the repository settings if desired. No settings were changed here. |
| [Current main branch](https://github.com/Shanthos-12/capstone-project-CS5998/tree/main) | Public at `3202cbadf233f0780dde536c05aac974a49ad17e`; replay and workflow code present. | Commit/push the reviewed Step 7D and Step 7E files. |
| Step 7D and final handoff paths | `src/streamcast/reproduction.py`, the checked Step 7B result document and `docs/final-handoff/README.md` were absent from the published `main` tree. | Recheck exact file URLs after pushing. Local staging is not publication. |

The earlier browser/web fetch failed, and sandboxed DNS was unavailable. The recorded successful check used an approved anonymous HTTPS API request. No token was requested, read or included. Full branch/head/path observations are in [the audit](evidence/access-audit.json).

## 2. Artifacts and supporting links

| Item | Access actually checked | Status |
| --- | --- | --- |
| Annual input/model/results archive | Local file readable; archive checksum and all 148 member identities verified. Restored to a different local directory and smoke-tested. | **Local ready; distribution pending.** No remote archive URL was supplied/discovered. |
| Public source data | Official URLs, local acquisition records, sizes and checksums are retained in the [source inventory](evidence/source-manifests.json) and archive. | Local identity verified; official source URLs documented. Availability of every upstream URL was not freshly downloaded/tested. |
| Saved comparisons and figures | Indexed repository files exist locally; new evidence is organized for publication. | Publication of new files still needed. |
| Full benchmark/recovery/reproduction records | Ignored local artifact directories identified in the [evidence index](StreamCast_Evidence_Index.md). | Local evidence available; full directories are not included in the annual archive or assumed public. Curated result documents are supplied for Git. |
| Checkpoint presentation and documents | Google Drive search for `StreamCast` returned four native files, including the [checkpoint presentation](https://docs.google.com/presentation/d/1xkViwFzP8z0Yfb131e-sdOzQUqzrZa1JSdt0Ewyf2ZQ/edit). Their metadata reported `shared: false`. | Owner-connected discovery succeeded; assessor/anonymous access was not established. Sharing was not changed. |
| Recording | No recording was returned by that StreamCast-named search or linked in the searched local documentation. | No recording URL/duration/access verified. This does not prove no recording exists elsewhere. |
| Running system | Owned loopback HTTP server verified the restored application. | Local operation verified. `127.0.0.1` is not an assessor-accessible hosted link. |
| Final report | Earlier technical checkpoint documents exist. | Final annual report of approximately 25–30 pages, with reflection and completed reproducibility appendix, is not supplied by this handoff. |

Archive release: `artifacts/handoff/step7e-2026-12-22-v2/streamcast-annual-assets.zip`, 1,161,612,785 bytes, SHA-256 `2be5fa0b346182740f9b51810d59d75c2572bb0583a68c8abd48f6cd40f8f9bf`. Keep this large archive outside Git. Its [manifest](evidence/annual-assets.manifest.json) and [run guide](StreamCast_Final_Run_Guide.md#4-restore-the-separate-asset-archive) make the distribution requirement concrete. No upload or external sharing change was performed.

## 3. What the supplied course guide requires

The user-supplied **CS5998 Capstone Project – Student Guide**, section “Milestone 3: Final Submission,” lists:

1. Final report of approximately **25–30 pages**, including a short reflection on limitations and trade-offs.
2. **Code and/or system link**, with the guide also requesting a public GitHub repository and meaningful commits.
3. **Reproducibility checklist (Appendix A)** included in the final report.

The maximum-six-minute demo is explicitly listed under **Milestone 2: Technical Checkpoint**. Do not assume that duration or a new video is a mandatory final-submission item unless the final portal/supervisor also specifies it. Existing checkpoint scripts/slides are supporting historical material, not a substitute for the final annual report. This handoff prepares supporting engineering evidence; it does not claim that all university deliverables have been submitted.

Source consulted: user-provided text attachment `fc6762c1-5dee-4c30-9694-af638c846312/Pasted text.txt`, final-submission section and reproducibility appendix. No final portal instructions were available for verification. The text has inconsistent final-weight figures, so this package does not resolve or restate a final mark weighting.

## 4. Release actions remaining

- [ ] Review, commit and push the Step 7D/7E source, tests, curated evidence and documentation; keep `.idea/`, environments and large artifacts out of Git.
- [ ] Open the explicit `main` repository link without signing in and confirm the new handoff and reproduction files are visible.
- [ ] Put the exact archive and checksum sidecar in course-approved storage; record its actual download URL and access policy here. Verify it from an assessor-equivalent session and confirm the downloaded archive checksum. Do not place credentials in the report.
- [ ] Finalize the approximately 25–30-page annual report, using the indexed evidence, limitations and [Appendix A](Appendix_A_Reproducibility_Checklist.md).
- [ ] Check the university portal for any additional final file-format, video or upload-field requirements. For any submitted recording, verify playback, sharing and the applicable duration rule.
- [ ] Open every submitted link as an assessor and confirm the final report embeds readable figures/tables. An owner-connected Drive result alone is insufficient.

These are publication and assessment tasks. Further model tuning, Kafka, a new model family and another accuracy evaluation are not prerequisites for closing the existing implementation scope.
