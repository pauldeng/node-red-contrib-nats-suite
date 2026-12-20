# Editor UI review

This file records the review of every node dialog against the rubric in the
plan (section 18). The screenshots come from `REVIEW=1 npx playwright test review`
and go to `.ui-review/` (not in git). Each finding names the node, the mode,
the rubric item, and one screenshot.

Round 1: 2026-12-19, 504 screenshots (11 nodes, every mode, light and dark,
800x600 to 2560x1440, help panels, canvas), Node-RED 5.0.12. Reference: the
core `mqtt in`, `mqtt out` and `mqtt-broker` dialogs.

## Conventions for all nodes

The T7 tasks apply these rules to every dialog. They come from the findings
below, the review of another vendor, and the core MQTT dialogs.

1. **Layout.** Use standard `form-row` rows with the label on the left, as in
   `mqtt out`. Do not use bordered or collapsible panels. Keep the Node-RED
   default label width. A label never wraps to two lines: shorten it.
2. **Tabs.** When a dialog has more than eight rows, use `RED.tabs` with two
   tabs: "Properties" (the fields that most flows need) and "Advanced" (all
   other fields). The server config node may use three tabs, as
   `mqtt-broker` does: "Connection", "Security", "Advanced".
3. **Rows.** The order is Server, then the mode or operation select, then the
   fields for that mode. "Name" is the last row of the first tab, as in
   `mqtt out`. Hide (do not disable) the fields that do not apply to the
   selected mode.
4. **Debug logging.** Remove the "Enable Debug Logging" checkbox from the flow
   nodes. The "Debug logging" checkbox of the server config node (Advanced
   tab) controls all nodes that use that server. Old flows keep working; the
   saved per-node value is ignored (D29).
5. **Terms.** One label for each concept, in sentence case:
   - "Server", "Server URL" (config node), "Subject", "Stream", "Consumer",
     "Bucket", "Key", "Object", "Name"
   - "Operation" for a select of actions, "Mode" only in publish and
     subscribe
   - "Format" for the format of a payload that the node sends, "Output" for
     the format of a payload that the node gives to the flow
   - "Timeout" with the unit after the input: `[ 5000 ] ms`
6. **Tips.** Use at most one `form-tips` box in a dialog. Put other
   explanations in the help panel.
7. **Selects.** Each select shows a value when the dialog opens. The default
   is the first option.
8. **Checkbox rows.** Use one `label for` per control. The spacer before a
   checkbox is not a `label` element.
9. **Status on the canvas.** One wording for each state, 20 characters or
   fewer:
   - green dot "connected"
   - green dot "running" or "watching" for a long-lived job
   - yellow ring "connecting"
   - red ring "disconnected"
   - red ring "error: (short reason)"
     Do not show a yellow ring for a node that is ready.
10. **Canvas and palette.** The label is the name, else the operation and the
    target ("kv get orders"). Palette labels: "nats publish",
    "nats subscribe", "stream publish", "stream consume", "kv get", "kv put",
    "object get", "object put", "nats service", "server pool". Every flow
    node has `inputLabels` and `outputLabels`. `align: 'right'` only on a node
    without outputs. Icons (Font Awesome 4.7):
    - publish `fa-paper-plane`, subscribe `fa-rss`
    - stream publish `fa-upload`, stream consume `fa-download`
    - kv get `fa-key`, kv put `fa-pencil-square-o`
    - object get `fa-file-o`, object put `fa-cloud-upload`
    - service `fa-cogs`, server pool `fa-server`
11. **Help.** The Node-RED help format: one sentence, then "Inputs",
    "Outputs", and "Details". The `: name (type) : text` lines start at
    column 0 (indented lines show as raw text). One example and one link for
    each hard option.

## Findings

### All nodes

| Rubric | Screenshot                               | Finding                                                                                                              |
| ------ | ---------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| 9      | `kv-get/canvas-dark-1440x900.png`        | All 10 flow nodes use the same "N" icon.                                                                             |
| 9      | `kv-get/canvas-dark-1440x900.png`        | Status wording differs: "connected", "ready" with a yellow ring, "my-service (running)", "default-consumer (ready)". |
| 1      | `publish/requestMany-light-1440x900.png` | "Enable Debug Logging" is on the first screen of every node.                                                         |
| 3      | `publish/requestMany-light-1440x900.png` | Labels use title case and the prefix "NATS" ("NATS Server", "NATS Subject", "Data Format").                          |

### publish, subscribe, stream-publisher, stream-consumer, server

| Rubric | Screenshot                                   | Finding                                                                                                                                                                                                               |
| ------ | -------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 2      | `publish/requestMany-light-1440x900.png`     | Bordered, collapsible panels ("Basic Configuration", "Message Configuration") with the label above the field. This does not match `mqtt-out/default-light-1440x900.png`, and it makes the dialog about twice as tall. |
| 1      | `stream-consumer/consume-light-1440x900.png` | The first screen has about 20 fields in five panels.                                                                                                                                                                  |
| 6      | `stream-publisher/create-light-1440x900.png` | A tip box under almost every field (29 `form-tips` in the file).                                                                                                                                                      |
| 8      | `subscribe/dynamic-light-800x600.png`        | The dialog is clipped on the right at 800x600 (49 px horizontal scroll).                                                                                                                                              |
| 10     | `publish/help-light-1440x900.png`            | The help shows raw ": payload (any) :" lines because the lines are indented.                                                                                                                                          |

### kv-get, kv-put, object-get, object-put, service, server-pool

These dialogs already use `form-row` rows.

| Rubric | Screenshot                           | Finding                                                                                                 |
| ------ | ------------------------------------ | ------------------------------------------------------------------------------------------------------- |
| 1      | `kv-put/put-dark-1440x900.png`       | The bucket settings (eight fields) show for every operation; they belong on the Advanced tab.           |
| 2      | `service/service-light-1440x900.png` | Long labels wrap to two lines ("Service Name", "Endpoint Name", "Subject (optional)", "Group Subject"). |
| 3      | `kv-put/put-dark-1440x900.png`       | "Bucket Name", "Marker TTL (ms)": rename to "Bucket" and "Marker TTL" with "ms" after the input.        |

### server (config node)

| Rubric | Screenshot                          | Finding                                                                                |
| ------ | ----------------------------------- | -------------------------------------------------------------------------------------- |
| 2      | `server/userpass-dark-1440x900.png` | Panels "Connection", "Security & Authentication", "Advanced Settings" instead of tabs. |
| 1      | `server/userpass-dark-1440x900.png` | "Enable Debug Logging" sits next to the URL; it belongs on the Advanced tab.           |

## Reviewer of another vendor

Gemini (`gemini-4-neon-medium`) reviewed the same screenshots and rubric
without these findings. It confirmed every finding above and added these:

| Rubric | Node                                                         | Finding                                                                                                        |
| ------ | ------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------- |
| 1      | publish                                                      | The auto-reply checkbox and its tip stay visible (disabled) outside reply mode.                                |
| 1      | stream-consumer                                              | Create mode hides the stream and consumer names but shows the pull options. Info mode shows the output format. |
| 6      | subscribe                                                    | An empty subject in static mode is not red when the dialog opens; it fails only on Done.                       |
| 9      | stream-publisher, kv-put, object-put                         | `align: 'right'` on nodes that have an output.                                                                 |
| 9      | all flow nodes                                               | No `inputLabels` or `outputLabels`.                                                                            |
| 11     | kv-get, kv-put, object-get, object-put, service, server-pool | Checkbox rows have two `label for` elements (a spacer and the text).                                           |

It also suggested the palette labels and icons in the conventions above.
