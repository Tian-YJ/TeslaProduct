# valueText 超长失败：具体是哪些 JSON data

统计时间：2026-09-10。队列失败 mle 约 6203 条，其中 **`Data too long for column 'valueText'` = 2668**（最多的一类失败）。

对照方式：从失败 spool 用同一套 `extractSensors` / `extractNvlink` 抽出将要写入 `valueText` 的值。MySQL 报错里的 `at row N` 与批次下标一致。

列宽：

- `{product}_testSensorData.valueText` = `VARCHAR(512)`
- `{product}_boardNvLink.valueText` = `VARCHAR(255)`（未进 widen 列表）

非数字就会走 `str(raw)` 整段塞进 `valueText`。超长的只有下面 **3 个 JSON 字段**，没有发现第四种。

---

## 1. `Tests[].Data.SensorData.Dies` → `testSensorData`

JSON 里 `Dies` **不是** 和 `GPU_AVG` 一样的 number 数组。每个采样点是一个 **dict**（该 die 上所有子序列）。解析器按标量处理：`valueText = str(dict)`，长度 1 KB～225 KB，远超 512。

| 产品 | 每个点的 dict 形态 | 实测 `str(dict)` 长度 |
|---|---|---|
| G548 | `DIE0_AVG` / `DIE1_AVG` / `DIE0_OFFSET_MAX` / `nvvdd0` / `ClkGpc partition *` / `ADC_*` / `Die_Key` … | 约 1.3～3.1 KB |
| G558 | `DIE_AVG (UGD_0)`、`GPC*_AVG (UGD_0)`、`BJT_SCI*`、`INPUT_SUM_ISENSE_POWER` 等，**一个点可有 100+ key**，每个 key 又是长数组 | 约 1.4 KB～225 KB |

G548 一个点的 key 示例：

```text
DIE0_OFFSET_MAX, DIE0_AVG, DIE0_MIN, DIE0_GPC_OFFSET_MAX, DIE0_GPC_AVG, DIE0_GPC_MIN,
OUTPUT_DIE0, nvvdd0, ClkGpc partition 0..3, ADC_SYS0, ADC_GPC0..3, Die_Key
```

（`Dies` 数组长度 = die 个数，G548 常见 2，G558 常见 4：UGD_0 / UGD_1 / IODN_0 / IODS_0）

G558 `SensorData.Dies[0]` 开头：

```python
{
  "DIE_AVG (UGD_0)": [42.9375, None, None, ...],
  "DIE_GPC_OFFSET_MAX (UGD_0)": [...],
  "GPC0_AVG (UGD_0)": [...],
  ...  # 该点共约 118 个 key
}
```

对得上的失败例：

- `GpuPcieCheck` id=691，报错 `at row 7218`：第 7218 条 sensor 正好是 `sensorName=Dies`，`len=222816`
- `Nvlink_S1` id=690，报错 `at row 4753`：同样是 `Dies`，`len=147684`
- FC2 小文件 id=20082，报错 `at row 142`：`Dies`，`len=1814`

出现最多的工站目录：`ONEDIAG_SAMSUNG_THERMAL/BoardTestT624_GEMM100`、`ONEDIAG_BAT_THERMAL_C2C/0_BoardTestBAT`、`ONEDIAG_IOT/GpuPcieCheck`、`ONEDIAG_FCT_GPU_UT3/*`、`ONEDIAG_FCT_GPU/8_BoardTestMST`（200 MB MST 也是同一字段，decode/insert 可到 8–10 分钟后仍失败）。

---

## 2. `GpuSummary.NvLinkLinkInfo.*.PerLinkInfo` → `boardNvLink`

`extractNvlink` 走到非 dict 嵌套就整包 `emit`。`PerLinkInfo` 是 **link 对象数组**，`str(list)` 约 **12～25 KB**（列只有 255）。

结构：

```python
"NvLinkLinkInfo": {
  "0": {
    "PerLinkInfo": [
      {
        "NvLinkID": 0,
        "RemoteDeviceName": "GPU 0 [1] [0008:06:00.0]",
        "RemoteDeviceNodeId": 0,
        "RemoteLinkId": 0,
        "LineRateMbps": 212500,
        "LinkStatus": "ACTIVE",
        "RxSublinkStatus": "HIGH_SPEED",
        "TxSublinkStatus": "HIGH_SPEED",
        "LineCodeMode": "NRZ",
        ...
      },
      ...
    ]
  }
}
```

写入行：`sourceSection=NvLinkLinkInfo`，`linkName=0`，`fieldName=PerLinkInfo`。

`NvlinkPulsy_GpuPulsePower4kHz` id=18267 报错 `at row 1`：前面几条 nvlink 标量能进 255，第一条超长 INSERT 就是这段 `PerLinkInfo`（`len=12751`）。无 Tests 的 pulse 文件整份失败都是 nvlink，不是 sensor。

---

## 3. `GpuSummary.NvLinkErrorCounterInfo.*.CounterData` → `boardNvLink`

同样是 **数组整包**，`str(list)` 约 **43～261 KB**。

```python
"NvLinkErrorCounterInfo": {
  "0": {
    "CounterData": [
      {
        "Link": 0,
        "OverThreshold": True,
        "Counters": [
          {"Type": "rx_crc_flit", "ThresholdType": "count", "Value": 0, "Threshold": 0, "Lane": -1, "SkipCheck": True},
          {"Type": "tx_replay", ...},
          ...
        ]
      },
      ...
    ]
  }
}
```

写入行：`sourceSection=NvLinkErrorCounterInfo`，`fieldName=CounterData`。

`Nvlink_S1` 上同一文件可到 `len=226421` / `246339`。

---

## 不是这些 data

`GPU_AVG`、`ClkGpc`、`INPUT_*` 等 number 序列走 `valueNumber`，不碰 `valueText`。  
失败样本里，**唯一**进入 `valueText` 且超 512 的 sensor 名是 **`Dies`**。

---

## 解析器为何会写成 valueText

```python
# extractSensors: 非 int/float → str(整个 Dies dict)
# extractNvlink.emit: 非 int/float → str(整个 PerLinkInfo / CounterData 数组)
```

正确拆法（尚未改代码）：

- `Dies`：按 die 子 key 展开成普通 sensor 序列（`DIE0_AVG` 等），不要 `str(dict)`
- `PerLinkInfo` / `CounterData`：按 link / counter 展开成多行标量，或单独 JSON 列，不要整数组进 `VARCHAR(255)`
