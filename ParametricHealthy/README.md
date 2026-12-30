# MLE 原始业务表、字段来源与真实值样例

本文档先按原始业务数据设计表和字段，非必要不添加分析字段（非原始业务字段）。字段、原始 JSONPath 与真实 value 一一对应列出。

下面全部为实际 MLE 文件解码后的真实值，不是模拟数据。`null` 表示该原始路径在对应样本中为空或不存在；`\u0000` 是原始字符串中的 NUL 字符，没有清洗。

## 一、设计原则

### 1. 原始层只保存两类字段

1. 原始 MLE 文件中真实存在的业务字段。
2. 为建立表关系、追踪文件来源和保证幂等写入所必需的技术字段。

### 2. 原始层不增加分析字段

以下字段或处理不得进入原始业务表：

- 不增加 `isValidTest`、`domainCode`、`stationFromPath`、`createdTimeFromPath`。
- 不增加 `resolveProduct`、`classifySensorName` 等规则推导字段。
- 不增加 `dieKeyN` 等由字段名称拆解得到的字段。
- 不根据明细重新计算 `min`、`max`、`avg`。
- 不过滤 value 为 `0` 的计数器。
- 不把数组拼接成逗号分隔字符串，数组保留为数组或原生 JSON。
- 不把空字符串、`null`、字段不存在三种状态强制合并。
- 不把 `false`、`0`、空数组当成无效数据删除。

### 3. 表关系

```text
mleReport
├── mleBoard
├── mleChip
├── mleRun
│   ├── mleGpu
│   │   └── mleGpuSummary
│   └── mleTest
│       ├── mlePStateTarget
│       ├── mleSensorPoint
│       ├── mleSensorSummaryValue
│       ├── mleTestPerf
│       └── mleNvLinkValue
└── mleDynamicValue
```

### 4. 必要技术字段

以下字段不是业务分析字段，但属于落库和数据追踪所必需的技术字段：

| 技术字段 | 用途 |
|---|---|
| `id` | 表内主键 |
| `reportId` | 关联所属 MLE 报告 |
| `runId` | 关联所属运行 |
| `gpuId` | 关联所属 GPU |
| `testId` | 关联所属测试 |
| `sourceFilePath` | 实际解码文件路径 |
| `sourcePackagePath` | 原始压缩包路径 |
| `sourceLogicalPath` | 文件在压缩包内的逻辑路径 |
| `sourceFileHash` | 文件幂等、去重和追踪 |
| `sourceJsonPath` | 动态字段在原始文档中的准确位置 |
| `sourceIndex` | 数组元素的原始下标 |

技术主键的实际值由落库系统生成，不属于 MLE 文件中的原始 value，因此本文不伪造技术主键值。

## 二、真实样本来源

### 1. 主样本

```text
解码文件：/home/tesla_product/TeslaProduct/MLEParser/spool/4fc4e00e5affc6e54304822c6b1906b5e306b9c94947810d614b73eba94524d8.mle
原始包：  /mnt/HDZipPackage/fxhc_1h_zip/2026/09/16/FXHC_TestData_GC21_2026091611_2026091612.zip
逻辑路径：FXHC_TestData_GC21_2026091611_2026091612.zip/FXHC_NA_692-2G540-0216-000_1653426036179_P_OSP_20260916T111730Z.zip/FXHC_NA_692-2G540-0216-000_1653426036179_P_ORT_20260916T024926Z/mods-ort-sp.mle
```

### 2. 性能数据样本

```text
/home/tesla_product/TeslaProduct/MLEParser/spool/92052ab79d3c4ea48405fe78cda3445e.mle
```

### 3. NVLink 数据样本

```text
/home/tesla_product/TeslaProduct/MLEParser/spool/e91b7e381e79085daacced4940c1da012f768f55af5aee8d5b1509b6f7d31408.mle
```

## 三、`mleReport`：报告级原始字段

一份 MLE 文件对应一条 `mleReport`。

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `reportVersion` | `$.ReportVersion` | `69` |
| `hostName` | `$.SystemInfo.Hostname` | `"GL-24"` |
| `osName` | `$.SystemInfo.OS` | `"Linux (x86_64)"` |
| `kernel` | `$.SystemInfo.Kernel` | `"5.15.0-1071-nvidia"` |
| `kernelDriver` | `$.SystemInfo.KernelDriver` | `4.31` |
| `modsVersion` | `$.SystemInfo.ModsVersion` | `"575.55"` |
| `rmVersion` | `$.SystemInfo.RmVersion` | `"rel/gpu_drv/r575/r575_00-205"` |
| `mlaVersion` | `$.SystemInfo.MlaVersion` | `"MLA (Internal) Version: 20.166"` |
| `mleVersion` | `$.SystemInfo.MleVersion` | `"21.0"` |
| `chipsetVid` | `$.SystemInfo.Chipset.Vid` | `"8086 (Intel)"` |
| `chipsetDid` | `$.SystemInfo.Chipset.Did` | `"1B81 (Intel-SapphireRapids)"` |
| `chipsetAspm` | `$.SystemInfo.Chipset.Aspm` | `"Disabled"` |

## 四、`mleBoard`：板卡原始字段

来源数组：`$.BoardInfo[]`

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `boardId` | `$.BoardInfo[0].BoardId` | `"0x0793"` |
| `boardSku` | `$.BoardInfo[0].BoardSku` | `"G540-0216"` |

## 五、`mleChip`：芯片、Fuse 与 InfoROM 原始字段

来源数组：`$.ChipInfo[]`

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `gpuIndex` | `$.ChipInfo[0].Gpu` | `0` |
| `chipRev` | `$.ChipInfo[0].ChipRev` | `"a1"` |
| `secFuse` | `$.ChipInfo[0].SecFuse` | `null` |
| `skuId` | `$.ChipInfo[0].SkuId` | `null` |
| `ecid` | `$.ChipInfo[0].Ecid` | `null` |
| `rawEcid` | `$.ChipInfo[0].RawEcid` | `null` |
| `foundry` | `$.ChipInfo[0].Foundry` | `"TSMC"` |
| `fbVendor` | `$.ChipInfo[0].FbVendor` | `"Hynix"` |
| `hbmRev` | `$.ChipInfo[0].HbmRev` | `"24Gb_12Hi"` |
| `romObject` | `$.ChipInfo[0].RomObject` | `"OBD (vObject:OBD (v2.1))"` |
| `romBuildDate` | `$.ChipInfo[0].RomBuildDate` | `"2026/08/26"` |
| `romMarketingName` | `$.ChipInfo[0].RomMarketingName` | `"NVIDIA B300 SXM6 AC\u0000\u0000\u0000\u0000\u0000"` |
| `romSerialNumber` | `$.ChipInfo[0].RomSerialNumber` | `"1653426036179\u0000\u0000\u0000"` |
| `romMemoryPartId` | `$.ChipInfo[0].RomMemoryPartId` | `"\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000"` |
| `romMemoryDateCode` | `$.ChipInfo[0].RomMemoryDateCode` | `"\u0000\u0000\u0000\u0000\u0000\u0000"` |
| `romProductPartNum` | `$.ChipInfo[0].RomProductPartNum` | `"692-2G540-0216-000\u0000\u0000"` |
| `rom699ProdPartNum` | `$.ChipInfo[0].Rom699ProdPartNum` | `"692-2G540-0216-000\u0000\u0000"` |

## 六、`mleRun`：运行级原始字段

来源数组：`$.ModsRuns[]`

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `sourceRunId` | `$.ModsRuns[0].Id` | `0` |
| `mleMode` | `$.ModsRuns[0].MleMode` | `0` |
| `commandScript` | `$.ModsRuns[0].CommandLine.Script` | `"gputest.js"` |
| `commandArgs` | `$.ModsRuns[0].CommandLine.Args` | 见下方完整原始值 |
| `finalRcNumber` | `$.ModsRuns[0].FinalRc.Number` | `0` |
| `finalRcText` | `$.ModsRuns[0].FinalRc.Text` | `"OK"` |
| `finalVirtualTestName` | `$.ModsRuns[0].FinalRc.VirtualTestName` | `null` |
| `finalVirtualTestDescription` | `$.ModsRuns[0].FinalRc.VirtualTestDescription` | `"0max"` |

`commandArgs` 完整真实值，共 929 个字符：

```text
-c2c_disable -c2c_verbose 1 -testarg 546 SkipBandwidthCheck true -rmkey RmOverrideSelfHostedMode 0 -nvlink_verbose 1 -timeout_ms 5000 -fsp_poll_timeout_ms 16000 -dump_stats -dump_inforom -disable_cutthru_war -print_enter_code -run_on_error -check_linkwidth 0 16 16 -check_linkspeed 0 8000,32000 -bg_gpu_usage 5000 -reset_boot_timeout_ms 30000 -nvlink_force_disable -nvlink_pwr_disable_l1 -bg_print_ms 50000 -bg_thermal_limit_margin 5000 -bg_bjt_temp 5000 -bg_sensed_voltage 5000 -bg_core_voltage 5000 -bg_int_temp 5000 -bg_power 5000 -bg_part_clocks Gpu.ClkGpc 5000 -bg_part_clocks Gpu.ClkXbar 5000 -bg_part_clocks Gpu.ClkM 5000 -bg_part_clocks Gpu.ClkSys 5000 -bg_part_clocks Gpu.ClkNvd 5000 -fuse_reset -enable_override_ovoc -disable_customer_boost -rmkey RmNvswitchGpioDetect 2 -inta_interrupts -testarg 146 Gen5Threshold 0 -skip 171 -ecc_verbose 0x2 -loops 10.0 -dev all -readspec pg540sku216_ort_sp.spc -only_pci_dev 17:00.0
```

## 七、`mleGpu`：GPU 原始字段

来源数组：`$.ModsRuns[0].Gpus[]`

### 1. 基础字段

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `gpuIndex` | `$.ModsRuns[0].Gpus[0].Gpu` | `0` |
| `deviceKey` | `$.ModsRuns[0].Gpus[0].Device_Key` | `0` |
| `gpuName` | `$.ModsRuns[0].Gpus[0].Name` | `"GPU 0 [17:00.0]"` |
| `product` | `$.ModsRuns[0].Gpus[0].Product` | `"NVIDIA B300 SXM6 AC"` |
| `serialNumber` | `$.ModsRuns[0].Gpus[0].SerialNumber` | `"1653426036179"` |
| `chipName` | `$.ModsRuns[0].Gpus[0].ChipName` | `"GB110"` |
| `deviceId` | `$.ModsRuns[0].Gpus[0].DeviceId` | `"0x3182"` |
| `deviceType` | `$.ModsRuns[0].Gpus[0].DeviceType` | `1` |
| `displayEn` | `$.ModsRuns[0].Gpus[0].DisplayEn` | `false` |
| `memorySizeMb` | `$.ModsRuns[0].Gpus[0].MemorySizeMb` | `276120` |
| `ramProtocol` | `$.ModsRuns[0].Gpus[0].RamProtocol` | `"HBM3"` |
| `pdi` | `$.ModsRuns[0].Gpus[0].Pdi` | `"0x6a433d2010c50a3b"` |
| `chipSkuFileVer` | `$.ModsRuns[0].Gpus[0].ChipSkuFileVer` | `null` |
| `devType` | `$.ModsRuns[0].Gpus[0].DevType` | `"Gpu"` |
| `pStateVer` | `$.ModsRuns[0].Gpus[0].PStateVer` | `5.0` |
| `nvvddMv` | `$.ModsRuns[0].Gpus[0].NvvddMv` | `0` |

### 2. Mask 字段

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `gpcMask` | `$.ModsRuns[0].Gpus[0].GpcMask` | `"0xff"` |
| `fbpMask` | `$.ModsRuns[0].Gpus[0].FbpMask` | `"0xffff"` |
| `fbioMask` | `$.ModsRuns[0].Gpus[0].FbioMask` | `"[3"` |
| `xpMask` | `$.ModsRuns[0].Gpus[0].XpMask` | `"0x03"` |
| `nvdecMask` | `$.ModsRuns[0].Gpus[0].NvdecMask` | `"0xef"` |
| `nvencMask` | `$.ModsRuns[0].Gpus[0].NvencMask` | `"0x00"` |
| `nvjpgMask` | `$.ModsRuns[0].Gpus[0].NvjpgMask` | `"0xef"` |
| `ofaMask` | `$.ModsRuns[0].Gpus[0].OfaMask` | `"0x02"` |
| `syspipeMask` | `$.ModsRuns[0].Gpus[0].SyspipeMask` | `"0xdf"` |
| `physicalId` | `$.ModsRuns[0].Gpus[0].PhysicalId` | `0` |
| `dramclkSpeedBinMHz` | `$.ModsRuns[0].Gpus[0].DramclkSpeedBinMHz` | `null` |
| `hsHubNvlMask` | `$.ModsRuns[0].Gpus[0].HsHubNvlMask` | `"0xef"` |
| `hsHubMask` | `$.ModsRuns[0].Gpus[0].HsHubMask` | `"0x01"` |
| `sysltcMask` | `$.ModsRuns[0].Gpus[0].SysltcMask` | `"0x01"` |
| `syspipeGfxMask` | `$.ModsRuns[0].Gpus[0].SyspipeGfxMask` | `"0x01"` |
| `gpcGfxMask` | `$.ModsRuns[0].Gpus[0].GpcGfxMask` | `"0x01"` |

### 3. 数组字段

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `cpcMasks` | `$.ModsRuns[0].Gpus[0].CpcMasks` | `["0x7","0x7","0x7","0x7","0x7","0x7","0x7","0x7"]` |
| `pacMask` | `$.ModsRuns[0].Gpus[0].PacMask` | `["0xff","0x7f","0xbf","0xff","0xff","0xfe","0xff","0xfb","0xfb","0xff","0xfe","0xff","0xff","0xbf","0x7f","0xff"]` |
| `c2cHbiMask` | `$.ModsRuns[0].Gpus[0].C2cHbiMask` | `["0x1ffff","0x1feff","0x1feff","0x1ffff","0x1ffff","0x1feff","0x1feff","0x1ffff"]` |
| `tpcGfxMasks` | `$.ModsRuns[0].Gpus[0].TpcGfxMasks` | `["0x0","0x0","0x0","0x0","0x0","0x0","0x0","0x7"]` |
| `eccEn` | `$.ModsRuns[0].Gpus[0].EccEn` | `["FBPA","L2","SM","L1DATA","L1TAG","CBU","SM_ICACHE","GCC","GPCMMU","HUBMMU_L2TLB","HUBMMU_HUBTLB","HUBMMU_FILLUNIT","GPCCS","FECS","SM_RAMS","HSHUBMMU","PMU","PCIE_P2PREQ","PCIE_XPL","PCIE_XTL","PCIE_CXL","LRC","SYSL2"]` |
| `pesMasks` | `$.ModsRuns[0].Gpus[0].PesMasks` | `["0x0","0x0","0x0","0x0","0x0","0x0","0x0","0x1"]` |
| `ropMasks` | `$.ModsRuns[0].Gpus[0].RopMasks` | `["0x0","0x0","0x0","0x0","0x0","0x0","0x0","0x1"]` |
| `tpcMasks` | `$.ModsRuns[0].Gpus[0].TpcMasks` | `["0x35c","0x3ff","0x3ff","0x3ff","0x3ff","0x3ff","0x3fe","0x3f7"]` |
| `l2Masks` | `$.ModsRuns[0].Gpus[0].L2Masks` | `["0x3","0x3","0x3","0x3","0x3","0x3","0x3","0x3","0x3","0x3","0x3","0x3","0x3","0x3","0x3","0x3"]` |
| `l2SliceMasks` | `$.ModsRuns[0].Gpus[0].L2SliceMasks` | `["0xfff","0xf7f","0xf7f","0xfff","0xfff","0xffe","0xfff","0xffd","0xffd","0xfff","0xffe","0xfff","0xfff","0xf7f","0xf7f","0xfff"]` |
| `pStates` | `$.ModsRuns[0].Gpus[0].PStates` | `["0"]` |

### 4. PCI 字段

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `pciBdf` | `$.ModsRuns[0].Gpus[0].PciInfo.Bdf` | `"17:00.0"` |
| `domain` | `$.ModsRuns[0].Gpus[0].PciInfo.Domain` | `0` |
| `bus` | `$.ModsRuns[0].Gpus[0].PciInfo.Bus` | `23` |
| `device` | `$.ModsRuns[0].Gpus[0].PciInfo.Device` | `0` |
| `function` | `$.ModsRuns[0].Gpus[0].PciInfo.Function` | `0` |
| `width` | `$.ModsRuns[0].Gpus[0].PciInfo.Width` | `16` |
| `aslmSupport` | `$.ModsRuns[0].Gpus[0].PciInfo.AslmSupport` | `false` |
| `linkSpeedGbps` | `$.ModsRuns[0].Gpus[0].PciInfo.LinkSpeedGbps` | `32` |
| `linkBandwidthGbps` | `$.ModsRuns[0].Gpus[0].PciInfo.LinkBandwidthGbps` | `512` |
| `aspm` | `$.ModsRuns[0].Gpus[0].PciInfo.Aspm` | `"Disabled"` |
| `aspmCya` | `$.ModsRuns[0].Gpus[0].PciInfo.AspmCya` | `"L1"` |

### 5. ROM、温度和 VF 字段

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `romVersion` | `$.ModsRuns[0].Gpus[0].Rom.Version` | `"97.10.52.00.17"` |
| `romVariant` | `$.ModsRuns[0].Gpus[0].Rom.Variant` | `"887-0"` |
| `romGuid` | `$.ModsRuns[0].Gpus[0].Rom.Guid` | `"0023B6F898F2408DB224B4302D5AA578"` |
| `initGpuTemperatureDegC` | `$.ModsRuns[0].Gpus[0].InitGpuTemperatureDegC` | `29` |
| `vfCurvesPmu` | `$.ModsRuns[0].Gpus[0].VfCurves.Pmu` | `9.359999656677246` |
| `vfCurvesMaxPmu` | `$.ModsRuns[0].Gpus[0].VfCurves.MaxPmu` | `9.359999656677246` |
| `vfCurvesMods` | `$.ModsRuns[0].Gpus[0].VfCurves.Mods` | `8.12399959564209` |

## 八、`mleGpuSummary`：GPU 运行汇总原始字段

来源数组：`$.ModsRuns[0].GpuSummaries[]`

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `gpuIndex` | `$.ModsRuns[0].GpuSummaries[0].Gpu` | `0` |
| `startTime` | `$.ModsRuns[0].GpuSummaries[0].StartTime` | `"2026-09-16 05:23:14+08:00"` |
| `endTime` | `$.ModsRuns[0].GpuSummaries[0].EndTime` | `"2026-09-16 11:16:32+08:00"` |
| `durationMs` | `$.ModsRuns[0].GpuSummaries[0].DurationMs` | `21198722` |
| `finalRc` | `$.ModsRuns[0].GpuSummaries[0].FinalRc` | `0` |

## 九、`mleTest`：测试原始字段

主样本取 `$.ModsRuns[0].Tests[1]`，测试名称为 `CaskLinpackHMMAgemm`。

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `gpuIndex` | `$.ModsRuns[0].Tests[1].Gpu` | `0` |
| `deviceKey` | `$.ModsRuns[0].Tests[1].Device_Key` | `0` |
| `testSeq` | `$.ModsRuns[0].Tests[1].TestSeq` | `2` |
| `parentTestSeq` | `$.ModsRuns[0].Tests[1].ParentTestSeq` | `1` |
| `num` | `$.ModsRuns[0].Tests[1].Num` | `610` |
| `parentNum` | `$.ModsRuns[0].Tests[1].ParentNum` | `0` |
| `name` | `$.ModsRuns[0].Tests[1].Name` | `"CaskLinpackHMMAgemm"` |
| `virtualTestName` | `$.ModsRuns[0].Tests[1].VirtualTestName` | `null` |
| `virtualTestDescription` | `$.ModsRuns[0].Tests[1].VirtualTestDescription` | `null` |
| `startingPState` | `$.ModsRuns[0].Tests[1].StartingPState` | `"0.max"` |
| `startingPStateDesc` | `$.ModsRuns[0].Tests[1].StartingPStateDesc` | `"0max"` |
| `startTimeUs` | `$.ModsRuns[0].Tests[1].StartTimeUs` | `28397317` |
| `endTimeUs` | `$.ModsRuns[0].Tests[1].EndTimeUs` | `1830705948` |
| `gflops` | `$.ModsRuns[0].Tests[1].GFlops` | `null` |
| `durationUs` | `$.ModsRuns[0].Tests[1].DurationUs` | `1802308631` |
| `rc` | `$.ModsRuns[0].Tests[1].Rc` | `0` |
| `rcText` | `$.ModsRuns[0].Tests[1].RcText` | `"OK"` |
| `progressStep` | `$.ModsRuns[0].Tests[1].Progress.Step` | `1800001` |
| `progressMaxSteps` | `$.ModsRuns[0].Tests[1].Progress.MaxSteps` | `1800001` |
| `progressPercent` | `$.ModsRuns[0].Tests[1].Progress.Percent` | `"100.000000"` |

## 十、`mlePStateTarget`：PState 目标原始字段

主样本取 `$.ModsRuns[0].Tests[0]`，测试名称为 `SetPState`。

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `pcieSpeed` | `$.ModsRuns[0].Tests[0].Data.PStateTarget.PcieSpeed` | `32000.0` |
| `clkM` | `$.ModsRuns[0].Tests[0].Data.PStateTarget.ClkM` | `3996.0` |
| `clkGpc` | `$.ModsRuns[0].Tests[0].Data.PStateTarget.ClkGpc` | `2032.0` |
| `clkXbar` | `$.ModsRuns[0].Tests[0].Data.PStateTarget.ClkXbar` | `1972.0` |
| `clkSys` | `$.ModsRuns[0].Tests[0].Data.PStateTarget.ClkSys` | `1950.0` |
| `clkPwr` | `$.ModsRuns[0].Tests[0].Data.PStateTarget.ClkPwr` | `null` |
| `clkNvd` | `$.ModsRuns[0].Tests[0].Data.PStateTarget.ClkNvd` | `1860.0` |
| `clkPexGen` | `$.ModsRuns[0].Tests[0].Data.PStateTarget.ClkPexGen` | `6` |
| `nvvdd` | `$.ModsRuns[0].Tests[0].Data.PStateTarget.Nvvdd` | `885.0` |
| `msvdd` | `$.ModsRuns[0].Tests[0].Data.PStateTarget.Msvdd` | `null` |

## 十一、`mleSensorPoint`：传感器时序原始值

一个传感器在一个测试中的每个采样点对应一行，不计算、不聚合、不丢弃零值。

真实样例：

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `sensorName` | 原始对象 key：`GPU_OFFSET_MAX` | `"GPU_OFFSET_MAX"` |
| `sensorUnit` | `$.ModsRuns[0].Units.SensorInfo.GPU_OFFSET_MAX.Unit` | `"C"` |
| `sourceIndex` | 原始数组下标 | `7` |
| `timestampUs` | `$.ModsRuns[0].Tests[1].Data.SensorData.TestTimestampsUs[7]` | `4979547` |
| `valueNumber` | `$.ModsRuns[0].Tests[1].Data.SensorData.GPU_OFFSET_MAX[7]` | `58.1875` |
| `valueText` | 同一原始 value 的文本型承载列 | `null` |

建议原始 value 按真实类型分别存放：

| 字段 | 用途 |
|---|---|
| `valueNumber` | 原始整数或浮点数 |
| `valueText` | 原始字符串 |
| `valueBoolean` | 原始布尔值 |
| `valueJson` | 原始对象或数组 |

同一行只使用与原始类型一致的一列，其余列为 `null`，不把所有 value 强制转换成字符串。

## 十二、`mleSensorSummaryValue`：传感器汇总原始值

该表只保存 MLE 文件原本给出的 summary 字段，不根据 `mleSensorPoint` 重新计算。

真实样例：

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `sensorName` | 原始对象 key：`GPU_OFFSET_MAX` | `"GPU_OFFSET_MAX"` |
| `rawFieldName` | 原始对象 key：`Min` | `"Min"` |
| `rawDataType` | 原始 value 类型 | `"number"` |
| `valueNumber` | `$.ModsRuns[0].Tests[1].Results.SensorSummary.GPU_OFFSET_MAX.Min` | `58.1875` |
| `valueText` | 同一原始 value 的文本型承载列 | `null` |
| `valueBoolean` | 同一原始 value 的布尔型承载列 | `null` |
| `valueJson` | 同一原始 value 的对象或数组承载列 | `null` |

## 十三、`mleTestPerf`：测试性能原始字段

真实样本取性能数据文件中的 `$.ModsRuns[0].Tests[3]`，测试名称为 `CaskLinpackHMMAgemm`。

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `name` | `$.ModsRuns[0].Tests[3].Name` | `"CaskLinpackHMMAgemm"` |
| `percentSmThroughput` | `$.ModsRuns[0].Tests[3].Data.PerfData[0].PercentSmThroughput` | `27.5` |
| `avgGpcClkMHz` | `$.ModsRuns[0].Tests[3].Data.PerfData[0].AvgGpcClkMHz` | `1867.263` |
| `timeTakenMs` | `$.ModsRuns[0].Tests[3].Data.PerfData[0].TimeTakenMs` | `852381.938` |
| `gFlops` | `$.ModsRuns[0].Tests[3].Data.PerfData[0].GFlops` | `620588.096` |

## 十四、`mleNvLinkValue`：NVLink 原始字段

NVLink 数据结构包含 Link 信息和 Error Counter 信息，均按文件中的原始值保存。

### 1. Link 真实值

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `deviceName` | NVLink Link 原始字段 `DeviceName` | `"GPU 0 [0008:06:00.0]"` |
| `nodeId` | NVLink Link 原始字段 `NodeId` | `0` |
| `timestamp` | NVLink Link 原始字段 `Timestamp` | `33631724688` |
| `nvLinkId` | NVLink Link 原始字段 `NvLinkId` | `0` |
| `lineRateMbps` | NVLink Link 原始字段 `LineRateMbps` | `212500` |
| `linkStatus` | NVLink Link 原始字段 `LinkStatus` | `"ACTIVE"` |
| `fomValue0` | NVLink Link 原始字段 `FomValues[0]` | `189` |

同一条 Link 的其他真实字段：

```text
RemoteDeviceName    = "GPU 0 [1] [0008:06:00.0]"
RemoteDeviceNodeId  = 0
RemoteLinkId        = 0
RefClockMhz         = 4294967295
LinkDataRateKibps   = 48165283
RxSublinkStatus     = "HIGH_SPEED"
TxSublinkStatus     = "HIGH_SPEED"
LineCodeMode        = "NRZ"
BlockCodeMode       = "OFF"
RxdetLaneMask       = 0
FomValues           = [189,77]
CableController     = "INIT FAILED"
CcBezelMarking      = ""
CcModuleLinkMask    = 0
CcModuleType        = "UNDEFINED"
CcModuleState       = "UNKNOWN"
```

### 2. Error Counter 真实值

| 字段 | 原始字段来源 | 真实 value |
|---|---|---|
| `prevTestSeq` | NVLink Error 原始字段 `PrevTestSeq` | `0` |
| `elapsedTimeSec` | NVLink Error 原始字段 `ElapsedTimeSec` | `0.1420000046491623` |
| `overThreshold` | NVLink Error 原始字段 `OverThreshold` | `true` |
| `linkId` | NVLink Error 原始字段 `LinkId` | `0` |
| `counterType` | NVLink Error 原始字段 `Type` | `"link_err_recovery"` |
| `counterValue` | NVLink Error 原始字段 `Value` | `0` |
| `counterLane` | NVLink Error 原始字段 `Lane` | `-1` |
| `skipCheck` | NVLink Error 原始字段 `SkipCheck` | `false` |

其他真实 Error Counter：

```text
Type="raw_lane_ber", Value=2e-09, Threshold=-1.0, Lane=0, ThresholdType="ber", SkipCheck=false
Type="raw_total_ber", Value=3e-09, Threshold=5e-07, Lane=-1, ThresholdType="ber", SkipCheck=false
```

`counterValue=0`、`skipCheck=false`、`Lane=-1` 都是有效原始值，必须保存。

## 十五、`mleDynamicValue`：未固定结构的原始字段

仅当某段原始结构不能稳定映射到固定业务表时，才进入动态原始值表。该表不是分析结果表。

`$.ModsRunsSummary[0]` 的完整真实原始对象：

```json
{"Gpu":0,"Device_Key":0,"TotalDurationMs":21198722}
```

拆成叶子字段后：

| `sourceJsonPath` | `rawFieldName` | `rawDataType` | 真实 value |
|---|---|---|---|
| `$.ModsRunsSummary[0].Gpu` | `Gpu` | `number` | `0` |
| `$.ModsRunsSummary[0].Device_Key` | `Device_Key` | `number` | `0` |
| `$.ModsRunsSummary[0].TotalDurationMs` | `TotalDurationMs` | `number` | `21198722` |

建议字段：

| 字段 | 用途 |
|---|---|
| `sourceJsonPath` | 原始 JSONPath，保持准确可追溯 |
| `rawFieldName` | 原始字段名称，不改写 |
| `rawDataType` | `null`、`boolean`、`number`、`string`、`array` 或 `object` |
| `valueNumber` | 原始数值 |
| `valueText` | 原始字符串 |
| `valueBoolean` | 原始布尔值 |
| `valueJson` | 原始数组或对象 |
| `sourceIndex` | 原始数组下标；非数组元素可为 `null` |

## 十六、原始字段字典

### 1. `mleFieldDictionary.csv`

用于登记已稳定映射到固定表的原始字段，建议列：

```text
tableName,columnName,sourceJsonPath,sourceFieldName,sourceDataType,isNullable,description
```

规则：

- `sourceJsonPath` 必须来自实际 MLE 文件。
- `sourceFieldName` 保留原始大小写和下划线。
- `sourceDataType` 按实际 value 类型登记。
- 不在字典中写分析公式或业务推断规则。

### 2. `mleDynamicFieldDictionary.csv`

用于登记尚未固化成列的动态原始字段，建议列：

```text
sourceJsonPath,rawFieldName,rawDataType,targetTable,firstSeenFileHash,description
```

规则：

- 只登记实际出现过的路径。
- 不把同名不同路径字段强制合并。
- 后续确认结构稳定后，可以迁移到固定业务表，但原始路径仍需保留。

## 十七、最终约束

1. 先完整接收原始业务字段，再建设分析层。
2. 原始业务表不承担指标计算、分类、推断、清洗和标签生成。
3. 原始名称、原始类型、原始顺序、原始数组下标和原始 JSONPath 均应可追溯。
4. 真实的 `0`、`false`、空字符串、空数组、`null` 和字段不存在不得互相替代。
5. 原始字符串中的 `\u0000` 不在原始层删除；如分析层需要清洗，应另建清洗字段。
6. 数据库生成的 `id`、关联主键和写入时间不是 MLE 的原始业务 value，不伪造真实样例。
