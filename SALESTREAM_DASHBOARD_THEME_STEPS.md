# SaleStream Dashboard Theme Steps

Use this guide with `salestream_executive_dashboard_v5.lvdash.json`.
The goal is the dark Quantro look: dark canvas, orange and amber charts,
black and grey support colours, large charts, clean titles, and no clutter.

> Important: v5 keeps the proven v4 dashboard structure. It does not contain
> a dashboard theme block, because that block caused the earlier import
> error: `Failed to import dashboard: failed to parse serialized dashboard`.
> Chart colours are inside the widgets. Canvas and accent colours are set
> once in Databricks after import.

Menu labels can differ slightly by Databricks workspace version. If a label
is not visible, use the closest matching label in the same menu.

---

## 1. Import v5 as a new dashboard

1. Open Databricks.
2. In the left menu, open **Dashboards**.
3. Open the **...** menu on the Dashboards page.
4. Select **Import dashboard from file**.
5. Choose `salestream_executive_dashboard_v5.lvdash.json`.
6. Select **Import dashboard**.
7. If Databricks asks for a warehouse, select
   **Serverless Starter Warehouse**.
8. Do not delete the working v4 dashboard yet. Keep it as the backup until
   every v5 page has been checked.

Expected result: 7 pages open in this order:

1. Executive Overview
2. Sales Analysis
3. Product Deep Dive
4. Customer
5. Operations and Payment
6. Data Quality and Pipeline
7. Streaming Replay

---

## 2. Set Databricks appearance to Dark

1. Select your profile icon or initials.
2. Open **Settings** or **User settings**.
3. Find **Appearance** or **Theme**.
4. Select **Dark**.
5. Return to the imported dashboard and refresh the page.

This step controls the dark app and dashboard canvas. The import file does
not set the canvas colour.

---

## 3. Set the dashboard theme and accent colour

1. Open the v5 dashboard in edit mode.
2. Open the dashboard **...** menu.
3. Select **Settings**, **Dashboard settings**, or **Theme**, whichever your
   workspace shows.
4. Set the dashboard theme to **Dark** if that option is available.
5. Set the accent or primary colour to orange: `#F97316`.
6. If a colour palette is offered, choose the palette closest to orange,
   amber, grey, and black.
7. Save or apply the setting.
8. Refresh the dashboard once.

Do not select a blue palette. Blue is the default look that this theme is
meant to replace.

---

## 4. Check the colour meaning on every page

Use one meaning for each colour everywhere:

| Meaning | Colour |
|---|---|
| Main revenue and primary series | Orange `#F97316` |
| Secondary revenue series | Amber `#F59E0B` |
| Highlight or highest value | Gold `#FBBF24` |
| Support series | Light orange `#FB923C` |
| Neutral series | Grey `#9CA3AF` |
| Low-emphasis series | Dark grey `#6B7280` |
| Failed, loss-making, quarantine risk | Red-to-orange gradient |
| Heatmap low to high | Black, dark orange, orange, gold |

The v5 file already applies orange gradients to single-series charts and a
fixed orange, amber, gold, and grey palette to category charts.

### Category colour mapping

If Databricks shows editable category colours, keep this mapping on every
page so the same category always has the same colour:

| Category | Colour |
|---|---|
| Beverages | `#F97316` |
| Butchers | `#F59E0B` |
| Computers and electric accessories | `#FBBF24` |
| Electric household essentials | `#FB923C` |
| Food | `#D97706` |
| Furniture | `#9CA3AF` |
| Milk Products | `#6B7280` |
| Patisserie | `#FDE68A` |

Other fixed mappings:

- Online: orange `#F97316`; In-store: grey `#9CA3AF`.
- Discount APPLIED: orange `#F97316`.
- Discount NOT_APPLIED: dark grey `#6B7280`.
- Discount UNKNOWN: amber `#F59E0B`. UNKNOWN is never merged with APPLIED.

---

## 5. If import colours are ignored, edit one widget

Use this only for a chart that still shows default blue after the theme
steps above.

1. Open the dashboard in edit mode.
2. Select the chart widget.
3. Open the visualization editor.
4. Find **Color** or **Colour**.
5. For a single-series revenue, orders, or trend chart, set the colour to
   orange `#F97316`.
6. For failed rate, loss-making orders, or quarantine, use red `#DC2626`
   or the red-to-orange range in Section 4.
7. For a category chart, apply the category mapping in Section 4.
8. Remove or hide the legend only when the chart title and axis already say
   the same thing. Keep the legend for category trend, RFM segment, Online
   vs In-store, and quarantine reason charts.
9. Save the widget, then check the same chart type on the next page before
   editing more widgets.

Do not edit SQL queries to fix colour. Colour is a visualization setting.

---

## 6. Page order and layout check

Keep the page order from Section 1. Do not move Data Quality or Streaming
before Executive Overview; the mentor demo should start with business KPIs.

Check each page from top to bottom:

- Page title is on its own line.
- Subtitle is short and on the next line.
- Executive counters show 3 cards per row.
- Main charts are full width and tall enough to read without zooming.
- Paired charts are equal height.
- Tables are full width.
- No chart overlaps another chart.
- No legend covers bars, lines, or labels.
- Long category, state, city, and customer names are readable.
- Revenue charts are orange or amber, not default blue.
- Failed, loss-making, and quarantine charts use the red-to-orange range.

If one chart is still small, drag its lower-right resize handle down first.
Increase height before increasing width; full-width charts already use the
full dashboard grid.

---

## 7. Publish the dashboard

1. Finish the page checks in Section 6.
2. Select **Publish**.
3. Keep the Serverless Starter Warehouse selected if Databricks asks.
4. Confirm publishing.
5. Open the published dashboard once.
6. Check Executive Overview first, then Sales Analysis and Data Quality.
7. Share the published link only after the screenshot check below passes.

Keep the v4 dashboard until the published v5 dashboard is confirmed. Delete
or rename old dashboard copies only after v5 is accepted, so there is always
one working backup.

---

## 8. Screenshot check list

Send screenshots of these pages for the final look check:

1. Executive Overview: counters, daily trend, monthly revenue, category bars.
2. Sales Analysis: category chart and state ranking.
3. Product Deep Dive: top products table and one heatmap.
4. Customer: customer ranking and RFM donut.
5. Operations and Payment: gateway failure and discount status.
6. Data Quality and Pipeline: quarantine reasons and one table.
7. Streaming Replay: cumulative revenue chart.

For every screenshot, confirm:

- Dark canvas is visible.
- Orange is the main chart colour.
- No default blue chart remains.
- Titles are clean and not joined together.
- Charts are large and labels are readable.
- No widget shows `Invalid widget definition`.
- Revenue still says PAID orders only in the page subtitle.

If one widget is wrong, send that page screenshot only. Fix that widget
first; do not re-import the whole dashboard for one colour or size issue.
