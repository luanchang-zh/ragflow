// Copyright 2026 The InfiniFlow Authors. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

package dshmemory

import "embed"

// Files holds the DSH plugin assets staged during hook installation.
//
//go:embed package.json index.js
var Files embed.FS
