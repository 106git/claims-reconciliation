"""Generate inspectable Power BI project sources; Desktop must refresh and save the genuine PBIX."""

import argparse
import json
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "powerbi"
SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/"


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False), encoding="utf-8")


def literal(value):
    text = ("true" if value else "false") if isinstance(value, bool) else (str(value) + "D" if isinstance(value, (int, float)) else "'" + str(value).replace("'", "''") + "'")
    return {"expr": {"Literal": {"Value": text}}}


def field(table, name, measure=False):
    kind = "Measure" if measure else "Column"
    return {kind: {"Expression": {"SourceRef": {"Entity": table}}, "Property": name}}


def projection(table, name, measure=False):
    return {"field": field(table, name, measure), "queryRef": table + "." + name, "nativeQueryRef": name}


def visual(page, name, kind, x, y, width, height, title, roles=None, objects=None):
    y += 96  # Leave room for the branded, visible page heading.
    config = {"visualType": kind, "visualContainerObjects": {
        "title": [{"properties": {"show": literal(True), "text": literal(title), "fontSize": literal(12),
                                     "fontColor": {"solid": {"color": literal("#102b3a")}}}}],
        "background": [{"properties": {"show": literal(True), "color": {"solid": {"color": literal("#ffffff")}}, "transparency": literal(0)}}],
        "border": [{"properties": {"show": literal(True), "color": {"solid": {"color": literal("#dfe8e0")}}, "radius": literal(8)}}]
    }}
    if roles:
        config["query"] = {"queryState": {role: {"projections": values} for role, values in roles.items()}}
    defaults = {}
    if kind == 'card':
        defaults = {'labels': [{'properties': {'fontSize': literal(27), 'labelDisplayUnits': literal(1),
                    'color': {'solid': {'color': literal('#102b3a')}}}}],
                    'categoryLabels': [{'properties': {'show': literal(False)}}]}
    elif kind == 'tableEx':
        defaults = {'grid': [{'properties': {'textSize': literal(11), 'rowPadding': literal(3)}}],
                    'columnHeaders': [{'properties': {'backColor': {'solid': {'color': literal('#e5f1ec')}},
                    'fontColor': {'solid': {'color': literal('#102b3a')}}, 'fontSize': literal(11)}}]}
    config['objects'] = {**defaults, **(objects or {})}
    value = {"$schema": SCHEMA + "visualContainer/1.0.0/schema.json", "name": name,
             "position": {"x": x, "y": y, "z": 0, "width": width, "height": height, "tabOrder": 0},
             "visual": config}
    write(OUT / "Meridian.Report/definition/pages" / page / "visuals" / name / "visual.json", value)


def textbox(page, name, title, subtitle='', y=16, height=76, background='#102b3a', color='#ffffff', font_size=25):
    paragraphs = [{'textRuns': [{'value': title, 'textStyle': {'fontFamily': 'Segoe UI Semibold',
                   'fontSize': f'{font_size}px', 'color': color}}]}]
    if subtitle:
        paragraphs.append({'textRuns': [{'value': subtitle, 'textStyle': {'fontFamily': 'Segoe UI',
                           'fontSize': '12px', 'color': color}}]})
    value = {'$schema': SCHEMA + 'visualContainer/1.0.0/schema.json', 'name': name,
             'position': {'x': 24, 'y': y, 'z': 1, 'width': 1232, 'height': height, 'tabOrder': 0},
             'visual': {'visualType': 'textbox', 'objects': {'general': [{'properties': {'paragraphs': paragraphs}}]},
                        'visualContainerObjects': {
                            'background': [{'properties': {'show': literal(True),
                                           'color': {'solid': {'color': literal(background)}}, 'transparency': literal(0)}}],
                            'border': [{'properties': {'show': literal(False)}}]}}}
    write(OUT / 'Meridian.Report/definition/pages' / page / 'visuals' / name / 'visual.json', value)


def main():
    global OUT
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, default=OUT)
    parser.add_argument('--data-folder', type=Path)
    args = parser.parse_args()
    OUT = args.out
    OUT.mkdir(exist_ok=True)
    write(OUT / "Meridian.pbip", {"version": "1.0", "artifacts": [{"report": {"path": "Meridian.Report"}}],
                                  "settings": {"enableAutoRecovery": True}})
    write(OUT / "Meridian.Report/definition.pbir", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json",
        "version": "4.0", "datasetReference": {"byPath": {"path": "../Meridian.SemanticModel"}}})
    write(OUT / "Meridian.SemanticModel/definition.pbism", {"version": "4.0", "settings": {}})
    definitions = {
        "DimCustomer": ("dim_customer", {"customer_key": "string", "customer_id": "string", "revision": "int64",
                            "customer_name": "string", "state": "string", "valid_from": "dateTime", "valid_to": "dateTime", "is_current": "boolean"}),
        "DimPolicy": ("dim_policy", {"policy_key": "string", "policy_id": "string", "customer_id": "string", "revision": "int64",
                        "product": "string", "premium_cents": "int64", "valid_from": "dateTime", "valid_to": "dateTime", "is_current": "boolean"}),
        "DimDate": ("dim_date", {"date_key": "int64", "calendar_date": "dateTime", "year": "int64", "month_number": "int64",
                                  "month_name": "string", "quarter": "int64", "year_month": "string"}),
        "DimClaim": ("dim_claim", {"claim_key": "string", "claim_id": "string", "status": "string", "revision": "int64"}),
        "FactClaim": ("fact_claim", {"claim_key": "string", "claim_id": "string", "revision": "int64", "status": "string",
                                      "policy_key": "string", "customer_key": "string", "date_key": "int64", "valuation_date": "dateTime",
                                      "incurred_cents": "int64", "raw_id": "int64"}),
        "FactPayment": ("fact_payment", {"payment_key": "string", "payment_id": "string", "claim_key": "string", "claim_id": "string",
                                          "policy_key": "string", "customer_key": "string", "date_key": "int64", "payment_date": "dateTime",
                                          "kind": "string", "bank_reference": "string", "reverses_payment_id": "string",
                                          "amount_cents": "int64", "net_cents": "int64", "raw_id": "int64"}),
        'ReportControls': ('report_controls', {'claims': 'int64', 'incurred_cents': 'int64',
            'net_paid_cents': 'int64', 'outstanding_cents': 'int64', 'bronze_records': 'int64', 'quarantined_records': 'int64'}),
        'ReconciliationMetric': ('reconciliation_metric', {'metric': 'string'}),
        'AssessmentSnapshots': ('assessment_snapshots', {'stage': 'string', 'claims': 'int64',
            'incurred_cents': 'int64', 'net_paid_cents': 'int64', 'outstanding_cents': 'int64',
            'quarantined_records': 'int64', 'bronze_records': 'int64', 'captured_utc': 'string'}),
        'CorrectionTrace': ('correction_trace', {'claim_id': 'string', 'raw_id': 'int64',
            'original_cents': 'int64', 'corrected_cents': 'int64', 'original_digest': 'string',
            'original_preserved': 'boolean', 'proposed_by': 'string', 'reviewed_by': 'string',
            'status': 'string', 'correction_id': 'int64'})
    }
    mtypes = {"string": "type text", "int64": "Int64.Type", "dateTime": "type date", "boolean": "type logical"}
    tables = []
    for name, (file, columns) in definitions.items():
        types = ",".join('{"' + col + '",' + mtypes[kind] + '}' for col, kind in columns.items())
        selected = ",".join('"' + col + '"' for col in columns)
        expression = ["let", f'    Source = Csv.Document(File.Contents(DataFolder & "/{file}.csv"), [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),',
                      '    Headers = Table.PromoteHeaders(Source, [PromoteAllScalars=true]),',
                      f'    Selected = Table.SelectColumns(Headers, {{{selected}}}),',
                      f'    Typed = Table.TransformColumnTypes(Selected, {{{types}}}, "en-AU")', "in", "    Typed"]
        columns_json = []
        for col, kind in columns.items():
            item = {"name": col, "dataType": kind, "sourceColumn": col, "summarizeBy": "none"}
            if col.endswith("_key") or col == "raw_id":
                item["isHidden"] = True
            if kind == "dateTime":
                item["formatString"] = "dd MMM yyyy"
            columns_json.append(item)
        tables.append({"name": name, "columns": columns_json,
                       "partitions": [{"name": name, "mode": "import", "source": {"type": "m", "expression": expression}}]})
    measures = {
        "Claim Count": ("COUNTROWS(FactClaim)", "#,0"),
        "Incurred AUD": ("DIVIDE(SUM(FactClaim[incurred_cents]),100)", "$#,0.00;($#,0.00);$0.00"),
        "Net Paid AUD": ("DIVIDE(SUM(FactPayment[net_cents]),100)", "$#,0.00;($#,0.00);$0.00"),
        "Gross Paid AUD": ('CALCULATE(DIVIDE(SUM(FactPayment[amount_cents]),100),FactPayment[kind]="payment")', "$#,0.00"),
        "Reversals AUD": ('CALCULATE(DIVIDE(SUM(FactPayment[amount_cents]),100),FactPayment[kind]="reversal")', "$#,0.00"),
        "Outstanding AUD": ("[Incurred AUD]-[Net Paid AUD]", "$#,0.00;($#,0.00);$0.00"),
        "Payment Count": ("COUNTROWS(FactPayment)", "#,0"),
        "Settlement Ratio": ("DIVIDE([Net Paid AUD],[Incurred AUD])", "0.0%"),
        "Overpaid Claims": ('COUNTROWS(FILTER(VALUES(DimClaim[claim_key]),CALCULATE([Net Paid AUD])>CALCULATE([Incurred AUD])))', "#,0"),
        "Open Claims": ('CALCULATE([Claim Count],DimClaim[status]="open")', "#,0"),
        "Selected Claim": ('SELECTEDVALUE(DimClaim[claim_id],"Select a claim or use drill-through")', ""),
        "Control Difference AUD": ("[Incurred AUD]-[Net Paid AUD]-[Outstanding AUD]", "$#,0.00"),
        'SQL Control Value': ('VAR m=SELECTEDVALUE(ReconciliationMetric[metric]) RETURN SWITCH(m,'
             '"Claim count",MAX(ReportControls[claims]),"Incurred AUD",DIVIDE(MAX(ReportControls[incurred_cents]),100),'
             '"Net paid AUD",DIVIDE(MAX(ReportControls[net_paid_cents]),100),'
             '"Outstanding AUD",DIVIDE(MAX(ReportControls[outstanding_cents]),100))', '#,0.00'),
        'Report Value': ('VAR m=SELECTEDVALUE(ReconciliationMetric[metric]) RETURN SWITCH(m,'
             '"Claim count",CALCULATE([Claim Count],REMOVEFILTERS()),'
             '"Incurred AUD",CALCULATE([Incurred AUD],REMOVEFILTERS()),'
             '"Net paid AUD",CALCULATE([Net Paid AUD],REMOVEFILTERS()),'
             '"Outstanding AUD",CALCULATE([Outstanding AUD],REMOVEFILTERS()))', '#,0.00'),
        'Control Variance': ('[Report Value]-[SQL Control Value]', '#,0.00'),
        'Claim Count Variance': ('CALCULATE([Claim Count],REMOVEFILTERS())-MAX(ReportControls[claims])', '#,0'),
        'Incurred Variance AUD': ('CALCULATE([Incurred AUD],REMOVEFILTERS())-DIVIDE(MAX(ReportControls[incurred_cents]),100)', '$#,0.00;($#,0.00);$0.00'),
        'Payment Variance AUD': ('CALCULATE([Net Paid AUD],REMOVEFILTERS())-DIVIDE(MAX(ReportControls[net_paid_cents]),100)', '$#,0.00;($#,0.00);$0.00'),
        'Outstanding Variance AUD': ('CALCULATE([Outstanding AUD],REMOVEFILTERS())-DIVIDE(MAX(ReportControls[outstanding_cents]),100)', '$#,0.00;($#,0.00);$0.00'),
        'Reconciliation Status': ('IF(COUNTROWS(ReportControls)<>1,"Invalid SQL controls",'
             'IF(ABS([Claim Count Variance])+ABS([Incurred Variance AUD])+ABS([Payment Variance AUD])+'
             'ABS([Outstanding Variance AUD])<0.001,"Reconciled","Investigate"))', ''),
        'Baseline Claim Count': ('CALCULATE(MAX(AssessmentSnapshots[claims]),AssessmentSnapshots[stage]="baseline")', '#,0'),
        'Baseline Incurred AUD': ('DIVIDE(CALCULATE(MAX(AssessmentSnapshots[incurred_cents]),AssessmentSnapshots[stage]="baseline"),100)', '$#,0.00'),
        'Claims Added Since Baseline': ('CALCULATE([Claim Count],REMOVEFILTERS())-[Baseline Claim Count]', '#,0'),
        'Incurred Change Since Baseline AUD': ('CALCULATE([Incurred AUD],REMOVEFILTERS())-[Baseline Incurred AUD]', '$#,0.00;($#,0.00);$0.00'),
        'Corrected Claim Reported AUD': ('COALESCE(CALCULATE([Incurred AUD],REMOVEFILTERS(),'
             'TREATAS(VALUES(CorrectionTrace[claim_id]),DimClaim[claim_id])),0)', '$#,0.00'),
        'Snapshot Incurred AUD': ('IF(HASONEVALUE(AssessmentSnapshots[stage]),DIVIDE(SUM(AssessmentSnapshots[incurred_cents]),100))', '$#,0.00'),
        'Snapshot Paid AUD': ('IF(HASONEVALUE(AssessmentSnapshots[stage]),DIVIDE(SUM(AssessmentSnapshots[net_paid_cents]),100))', '$#,0.00'),
        'Snapshot Outstanding AUD': ('IF(HASONEVALUE(AssessmentSnapshots[stage]),DIVIDE(SUM(AssessmentSnapshots[outstanding_cents]),100))', '$#,0.00')
    }
    next(t for t in tables if t['name']=='FactClaim')['measures'] = [
        {"name": name, "expression": dax, "formatString": fmt, "displayFolder": "Insurance Operations"}
        for name, (dax, fmt) in measures.items()]
    relationships = []
    for fact in ("FactClaim", "FactPayment"):
        for key, dimension in (("customer_key", "DimCustomer"), ("policy_key", "DimPolicy"),
                               ("date_key", "DimDate"), ("claim_key", "DimClaim")):
            relationships.append({"name": str(uuid.uuid5(uuid.NAMESPACE_URL, fact + '.' + key)),
                                  "fromTable": fact, "fromColumn": key, "toTable": dimension, "toColumn": key,
                                  "fromCardinality": "many", "toCardinality": "one", "crossFilteringBehavior": "oneDirection"})
    folder = (args.data_folder or OUT / 'data').resolve().as_posix().replace('"', '""')
    write(OUT / "Meridian.SemanticModel/model.bim", {"compatibilityLevel": 1567, "model": {
        "culture": "en-AU", "defaultPowerBIDataSourceVersion": "powerBI_V3",
        "sourceQueryCulture": "en-AU", "tables": tables, "relationships": relationships,
        "expressions": [{"name": "DataFolder", "kind": "m", "expression": f'"{folder}" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]'}],
        "annotations": [{"name": "PBI_QueryOrder", "value": json.dumps(["DataFolder", *definitions])}]
    }})
    base = OUT / "Meridian.Report/definition"
    write(base / "version.json", {"$schema": SCHEMA + "versionMetadata/1.0.0/schema.json", "version": "2.0.0"})
    write(OUT / 'Meridian.Report/StaticResources/SharedResources/BaseThemes/Meridian.json', {
        'name': 'Meridian', 'dataColors': ['#087f79', '#234e63', '#80bca7', '#cc8e52'],
        'background': '#ffffff', 'foreground': '#102b3a', 'tableAccent': '#087f79'})
    write(base / "report.json", {"$schema": SCHEMA + "report/1.0.0/schema.json", "themeCollection": {
        "baseTheme": {"name": "CY24SU06", "reportVersionAtImport": "5.55", "type": "SharedResources"},
        'customTheme': {'name': 'Meridian', 'reportVersionAtImport': '5.55', 'type': 'SharedResources'}},
        'resourcePackages': [{'name': 'SharedResources', 'type': 'SharedResources', 'items': [
            {'name': 'Meridian', 'path': 'BaseThemes/Meridian.json', 'type': 'CustomTheme'}]}],
        "layoutOptimization": "None"})
    write(base / "pages/pages.json", {"$schema": SCHEMA + "pagesMetadata/1.0.0/schema.json",
                                      "pageOrder": ["Overview", "Claims", "ClaimDetail", 'Reconciliation', 'Correction'], "activePageName": "Overview"})
    for page, display in [("Overview", "01  Operations Overview"), ("Claims", "02  Claim Investigation"),
                          ("ClaimDetail", "03  Claim Drill-through"), ('Reconciliation', '04  SQL to Report Controls'),
                          ('Correction', '05  Source Correction')]:
        definition = {"$schema": SCHEMA + "page/1.0.0/schema.json", "name": page, "displayName": display,
                      "displayOption": "FitToPage", "height": 900, "width": 1280,
                      'objects': {'background': [{'properties': {'color': {'solid': {'color': literal('#f4f6f3')}},
                                  'transparency': literal(0)}}]}}
        if page == "ClaimDetail":
            definition["filterConfig"] = {"filters": [{"name": "ClaimFilter", "field": field("DimClaim", "claim_id"), "type": "Categorical"}]}
            definition["pageBinding"] = {"name": "ClaimDrillthrough", "type": "Drillthrough", "referenceScope": "Default",
                "acceptsFilterContext": "Default", "parameters": [{"name": "ClaimParameter", "boundFilter": "ClaimFilter", "fieldExpr": field("DimClaim", "claim_id")} ]}
        write(base / "pages" / page / "page.json", definition)
        textbox(page, 'MeridianHeader', 'MERIDIAN  /  '+display[4:].upper(),
                'SYNTHETIC INSURANCE OPERATIONS   ·   TECHNICAL ASSESSMENT   ·   AUD')
        textbox(page, 'MeridianFooter', 'LOCAL ASSESSMENT  /  Inspect source IDs, independent SQL controls and the dated evidence pack.',
                y=870, height=24, background='#f4f6f3', color='#536c77', font_size=10)
    for i, measure in enumerate(["Claim Count", "Incurred AUD", "Net Paid AUD", "Outstanding AUD"]):
        visual("Overview", "Metric"+str(i), "card", 24+i*310, 24, 290, 125, measure,
               {"Values": [projection("FactClaim", measure, True)]})
    visual("Overview", "StateExposure", "clusteredBarChart", 24, 175, 600, 300, "Incurred exposure by state",
           {"Category": [projection("DimCustomer", "state")], "Y": [projection("FactClaim", "Incurred AUD", True)]})
    visual("Overview", "ProductPayments", "clusteredColumnChart", 650, 175, 600, 300, "Incurred and paid by product",
           {"Category": [projection("DimPolicy", "product")], "Y": [projection("FactClaim", "Incurred AUD", True), projection("FactClaim", "Net Paid AUD", True)]})
    visual("Overview", "StateFilter", "slicer", 24, 500, 250, 260, "Filter by state", {"Values": [projection("DimCustomer", "state")]})
    visual("Overview", "StatusFilter", "slicer", 300, 500, 250, 260, "Claim status", {"Values": [projection("DimClaim", "status")]})
    for i, measure in enumerate(["Overpaid Claims", "Reversals AUD", "Settlement Ratio"]):
        visual("Overview", "Control"+str(i), "card", 580+i*225, 520, 205, 200, measure, {"Values": [projection("FactClaim", measure, True)]})
    visual("Claims", "ClaimSearch", "slicer", 24, 24, 300, 720, "Select claim / drill-through", {"Values": [projection("DimClaim", "claim_id")]})
    visual("Claims", "ClaimBalances", "tableEx", 350, 24, 900, 720, "Claim balances · right-click a claim to drill through",
           {"Values": [projection("DimClaim", "claim_id"), projection("DimCustomer", "state"),
                       *[projection("FactClaim", m, True) for m in ["Incurred AUD", "Net Paid AUD", "Outstanding AUD"]]]})
    visual("ClaimDetail", "SelectedClaim", "card", 24, 24, 600, 110, "Claim context", {"Values": [projection("FactClaim", "Selected Claim", True)]})
    for i, m in enumerate(["Incurred AUD", "Net Paid AUD", "Outstanding AUD"]):
        visual("ClaimDetail", "ClaimMetric"+str(i), "card", 24+i*410, 155, 390, 120, m, {"Values": [projection("FactClaim", m, True)]})
    visual("ClaimDetail", "ValuationLineage", "tableEx", 24, 300, 600, 440, "Accepted valuation and source lineage",
           {"Values": [projection("FactClaim", c) for c in ["claim_id", "revision", "valuation_date", "raw_id", "incurred_cents"]]})
    visual("ClaimDetail", "Payments", "tableEx", 650, 300, 600, 440, "Payments and compensating reversals",
           {"Values": [projection("FactPayment", c) for c in ["payment_id", "payment_date", "kind", "bank_reference", "net_cents"]]})
    for i, name in enumerate(['Reconciliation Status', 'Claim Count Variance', 'Incurred Variance AUD', 'Payment Variance AUD']):
        visual('Reconciliation', 'ControlMetric'+str(i), 'card', 24+i*310, 24, 290, 125, name,
               {'Values': [projection('FactClaim', name, True)]})
    visual('Reconciliation', 'IndependentControls', 'tableEx', 24, 180, 1232, 250,
           'Independent operational SQL vs full-portfolio DAX · all variances must be zero',
           {'Values': [projection('ReconciliationMetric', 'metric'), *[projection('FactClaim', n, True)
                       for n in ['SQL Control Value', 'Report Value', 'Control Variance']]]})
    visual('Reconciliation', 'Snapshots', 'tableEx', 24, 460, 1232, 165,
           'Captured warehouse snapshots · before and after the approved source correction',
           {'Values': [projection('AssessmentSnapshots', 'stage'), projection('AssessmentSnapshots', 'claims'),
                       *[projection('FactClaim', n, True) for n in ['Snapshot Incurred AUD', 'Snapshot Paid AUD', 'Snapshot Outstanding AUD']]]})
    textbox('Reconciliation', 'ControlNote', 'WHY THESE CONTROLS MATTER',
            'SQL controls come from the operational warehouse; report values are recalculated from imported facts. This page checks the full portfolio, regardless of slicers.',
            y=770, height=75, background='#e5f1ec', color='#102b3a')
    for i, name in enumerate(['Claim Count', 'Claims Added Since Baseline', 'Incurred Change Since Baseline AUD', 'Corrected Claim Reported AUD']):
        visual('Correction', 'CorrectionMetric'+str(i), 'card', 24+i*310, 24, 290, 125, name,
               {'Values': [projection('FactClaim', name, True)]})
    visual('Correction', 'SnapshotComparison', 'tableEx', 24, 180, 1232, 180,
           'Observed SQL snapshots · baseline → corrected',
           {'Values': [projection('AssessmentSnapshots', 'stage'), projection('AssessmentSnapshots', 'claims'),
                       *[projection('FactClaim', n, True) for n in ['Snapshot Incurred AUD', 'Snapshot Paid AUD', 'Snapshot Outstanding AUD']]]})
    visual('Correction', 'ApprovalLineage', 'tableEx', 24, 390, 1232, 235,
           'Immutable original → independent review → applied overlay',
           {'Values': [projection('CorrectionTrace', c) for c in ['claim_id', 'raw_id', 'original_cents',
              'corrected_cents', 'original_preserved', 'proposed_by', 'reviewed_by', 'status']]})
    textbox('Correction', 'CorrectionNote', 'ONE ACCEPTED CLAIM ADDED · AUD 1,250.00 LIABILITY ADDED · PAYMENTS UNCHANGED',
            'The negative source record was quarantined and contributed zero to baseline facts. Its approved correction adds AUD 1,250.00, not AUD 2,500.00. Original Bronze remains unchanged.',
            y=770, height=75, background='#e5f1ec', color='#102b3a')
    (OUT / "measures.dax").write_text("\n\n".join(name + " = " + dax for name,(dax,_) in measures.items()), encoding="utf-8")
    print("Power BI project generated. Open Meridian.pbip, refresh the CSV queries and save as Meridian.pbix in Desktop.")


if __name__ == "__main__":
    main()
