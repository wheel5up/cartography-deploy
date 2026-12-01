# SAM custom build (BuildMethod: makefile) for GoogleWorkspaceLoaderFunction.
#
# Same strategy as ../gcp-lambda-loader/Makefile: pip-install a trimmed
# dependency set, then vendor the pinned `cartography/` source tree from the
# wheel5up fork. googleapiclient bundles ~600 static discovery docs; only the
# two this sync builds are kept.
CARTOGRAPHY_GIT_REF ?= v0.0.1rc31
CARTOGRAPHY_FORK_URL ?= https://github.com/wheel5up/cartography.git
VENDOR_TMP := /tmp/cartography-vendor-src-googleworkspace

DISCOVERY_KEEP := admin.directory_v1 cloudidentity.v1

build-GoogleWorkspaceLoaderFunction:
	mkdir -p "$(ARTIFACTS_DIR)"
	cp src/handler.py "$(ARTIFACTS_DIR)/"
	pip install -r requirements.txt --target "$(ARTIFACTS_DIR)" --no-cache-dir
	cd "$(ARTIFACTS_DIR)/googleapiclient/discovery_cache/documents" && \
	  for f in *.json; do \
	    keep=0; for k in $(DISCOVERY_KEEP); do [ "$$f" = "$$k.json" ] && keep=1; done; \
	    [ $$keep = 1 ] || rm -f "$$f"; \
	  done
	find "$(ARTIFACTS_DIR)" -name "__pycache__" -type d -prune -exec rm -rf {} + 2>/dev/null || true
	# --- vendor cartography ---
	rm -rf $(VENDOR_TMP)
	git clone --depth 1 --branch "$(CARTOGRAPHY_GIT_REF)" "$(CARTOGRAPHY_FORK_URL)" $(VENDOR_TMP)
	cp -r $(VENDOR_TMP)/cartography "$(ARTIFACTS_DIR)/cartography"
	rm -rf $(VENDOR_TMP)
	find "$(ARTIFACTS_DIR)/cartography" -name "__pycache__" -type d -prune -exec rm -rf {} + 2>/dev/null || true
	# setuptools-scm normally generates _version.py; a raw clone has none.
	printf '%s\n' \
	  "__version__ = version = '$(CARTOGRAPHY_GIT_REF)-lambda-vendored'" \
	  "__version_tuple__ = version_tuple = (0, 0, 0, 'lambda-vendored')" \
	  "__commit_id__ = commit_id = None" \
	  > "$(ARTIFACTS_DIR)/cartography/_version.py"
	# Fail the build (not the first run) if trimming broke an import or a
	# discovery doc this sync builds.
	cd "$(ARTIFACTS_DIR)" && python -c "\
	import handler, cartography.intel.googleworkspace as g; \
	from google.auth.credentials import AnonymousCredentials as A; \
	g._initialize_resources(A()); \
	print('import and discovery check ok')"
