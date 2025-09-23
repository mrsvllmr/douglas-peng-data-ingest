# Order data

## Data sources

| Sales Channel      | Period                               | Source system   | Source table                           | Comment                                                                                                               |
| :----------------- | :----------------------------------- | :-------------- | :------------------------------------- | :-------------------------------------------------------------------------------------------------------------------- |
| Offline / B&M      | 2020-01-01 - 2023-02-01              | DB2             | `stg_prd.dwh.receipt_data`             | Relational data                                                                                                       |
| Offline / B&M      | >= 2023-02-01                        | Kafka           | `stg_prd.kafka.posreceipt_event`       | Kafka payload                                                                                                         |
| Online / ECOM      | >= 2021-02-01                        | Kafka           | `stg_prd.kafka.order_event_epp`        | Kafka payload; if an order has been delivered in both order lifecycles, the new lifecycle takes precedence            |

The following overview shows which tenants will be supplied with online data from which date:

| Tenant                                  | Data included since...               | Current shop system                  | Comment                                                                                                               |
| :-------------------------------------- | :----------------------------------- | :----------------------------------- | :-------------------------------------------------------------------------------------------------------------------- |
| BE, NL, PL, AT, CH, DE, ES, IT, DK      | >= 2023-02-01                        | EPP                                  |  Historic data sourced from DB2 (Details in Data-Catalog-Light)                                                       |
| CZ, SK                                  | >= 2018-10-01                        | Shopware 5/ EPP                      |  SK currently only from 2023-10-01                                                                                    |
| HR, SI                                  | >= 2021-10-01                        | Shopware 5                           |                                                                                                                       |
| HU                                      | >= 2022-10-01                        | Shopware 5                           |                                                                                                                       |
| RO                                      | >= 2021-10-01                        | Shopware 6                           |  RO currently not sourced from Kafka                                                                                  |
| BG                                      | >= 2022-10-01                        | Magento                              |                                                                                                                       |
| LT, LV, EE                              | >= 2023-01-01                        | e-Lab                                |                                                                                                                       |
| FR                                      | >= 2018-10-01                        | EPP                                  |  2018-2024/07 from DB2                                                                                                |
| PT                                      | >= 2016-10-01                        | Shopware 5                           |  PT currently Intake only (OrderCreated, OrderCancelled)                                                              |

<br>
<br>

## Lineage

The following screenshot shows the rough structure of the order data lineage. It essentially consists of the three sources mentioned above, supplemented by information on the relationship between orders and customers (`dl_crm__rel_customer_order`) and on the relationship between returns and their original receipts in the offline area (`receipt_data_ref_orig_bon_nr`).

The data is deduplicated and persisted in the DL layer. In addition, the Kafka sources are flattened (including any existing nested arrays).

In the CDW, there is one fct_sales model per source (online data divided into old and new order lifecycle). Finally, the four models are combined in the final model `cdw_sales__fct_sales`.

<figure markdown>
  ![canc](assets/order_data__lineage.png){: style="width:800px"}
  <figcaption></figcaption>
</figure>

<br>
<br>

## Scheduling

The lineage shown above is currently loaded daily at 5 am.

<br>
<br>

## Handling of sales, returns and the respective associated cancellations

### Sales and cancellations

*Offline*

There are different cases when it comes to offline receipt and/or position cancellations. The cases are as follows:

* "Bonstorno": Cancels a referenced receipt as a whole. The references between the receipts are formed by the columns `BONSTORNO_FILIALE_NR`, `BONSTORNO_KASSE_NR`, `BONSTORNO_BON_NR` and `BONSTORNO_VON_ZEITSTEMPEL`. If these columns are not null, then this is a "Bonstorno".
* "Sofort-/Zeilenstorno": Only cancels a specific position on the same receipt. The references between the positions are formed by the column `BONPOSSTORNO_POS_NR`.

It is also possible that a receipt is subject to a "Sofort-/Zeilenstorno" at first and afterwards gets cancelled as a whole via a "Bonstorno". In this case all positions have a `BONSTORNO_FILIALE_NR` etc., but also a `BONPOSSTORNO_POS_NR`.

*Online*

In the online sector, there are two order lifecycles. These are represented by different Kafka events (the new lifecylce events end with `%ByLogistics`). There are two variants with regard to sales and cancellations:

* `ConsignmentCancelled` or `ConsignmentCancelledByLogistics` event: This allows partial deliveries to be cancelled (counterpart to "Sofort- bzw. Zeilenstorno" in the offline area).
* `OrderCancelled` or `OrderCancelledByLogistics` event: These events cancel the entire order (counterpart to "Bonstorno" in the offline area).

<br>

Following you will find examples for the different sources and cases (the raw data and the display in the target table).

<br>

####  DB2 offline data (`dl_dwh__receipt_data`)

##### (1) Sofort-/Zeilenstorno

**(1.1) Receipt reference not available, position reference available (on both sales and cancellation positions!)**

*Source data*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__receipt_ref_not_available_position_ref_available.png){: style="width:800px"}
  <figcaption></figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__receipt_ref_not_available_position_ref_available__result.png){: style="width:800px"}
  <figcaption>Affected positions marked as cancelled (position_cancelled_ts, flags and amount columns filled accordingly).</figcaption>
</figure>

<br>

**(1.2) Receipt reference not available, position reference available (partially only on sales position!)**

*Source data*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__receipt_ref_not_available_position_ref_available_only_on_sales_position.png){: style="width:800px"}
  <figcaption></figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__receipt_ref_not_available_position_ref_available_only_on_sales_position__result.png){: style="width:800px"}
  <figcaption>Affected positions marked as cancelled (position_cancelled_ts, flags and amount columns filled accordingly).</figcaption>
</figure>

<br>

##### (2) Sofort-/Zeilenstorno and Bonstorno

**(2.1) Receipt reference available, position reference available**

*Source data*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__receipt_ref_available_position_ref_available.png){: style="width:800px"}
  <figcaption></figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__receipt_ref_available_position_ref_available__result.png){: style="width:800px"}
  <figcaption>Affected positions marked as cancelled (position_no 1 cancelled by position_no 3 on the same receipt, position_no 2 cancelled by the second receipt). Timestamps, flags and amounts set accordingly.</figcaption>
</figure>

<br>

##### (3) Bonstorno

**(3.1) Receipt reference available, position reference not available**

*Source data*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__receipt_ref_available_position_ref_not_available.png){: style="width:800px"}
  <figcaption></figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__receipt_ref_available_position_ref_not_available__result.png){: style="width:800px"}
  <figcaption>Affected receipt marked as cancelled (`order_cancelled_ts`, flags and amounts set accordingly).</figcaption>
</figure>

<br>
<br>

####  Kafka offline data (`dl_kafka__posreceipt_event`)

##### (1) Sofort-/Zeilenstorno

**(1.1) Receipt reference not available, position reference available (on both sales and cancellation positions!)**

*Source data*

<figure markdown>
  ![canc](assets/order_data__offline__posreceipt_event__receipt_ref_not_available_position_ref_available.png){: style="width:800px"}
  <figcaption></figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__offline__posreceipt_event__receipt_ref_not_available_position_ref_available__result.png){: style="width:800px"}
  <figcaption>Affected positions marked as cancelled (position_cancelled_ts, flags and amount columns filled accordingly).</figcaption>
</figure>

<br>

##### (2) Sofort-/Zeilenstorno and Bonstorno

**(2.1) Receipt reference available, position reference available**

*Source data*

<figure markdown>
  ![canc](assets/order_data__offline__posreceipt_event__receipt_ref_available_position_ref_available.png){: style="width:800px"}
  <figcaption></figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__offline__posreceipt_event__receipt_ref_available_position_ref_available__result.png){: style="width:800px"}
  <figcaption>Positions 1, 2, 3, 10 and 13 cancelled by other positions on the same receipt. Positions 5, 7, 9, 12 and 15 finally also cancelled by the second receipt. Timestamps, flags and amounts set accordingly.</figcaption>
</figure>

<br>

##### (3) Bonstorno

**(3.1) Receipt reference available, position reference not available**

*Source data*

<figure markdown>
  ![canc](assets/order_data__offline__posreceipt_event__receipt_ref_available_position_ref_not_available.png){: style="width:800px"}
  <figcaption></figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__offline__posreceipt_event__receipt_ref_available_position_ref_not_available__result.png){: style="width:800px"}
  <figcaption>Affected receipt marked as cancelled (`order_cancelled_ts`, flags and amounts set accordingly).</figcaption>
</figure>

<br>
<br>

####  Kafka online data (old lifecycle)

##### (1) ConsignmentCancelled event available

*Counterpart to position cancellation/ "Sofort-/Zeilenstorno" in the offline area*

**Source data**

<figure markdown>
  ![canc](assets/order_data__online__old_lifecycle__consignment_cancelled.png){: style="width:800px"}
  <figcaption>The screenshot shows the relevant columns from the events OrderCreated, OrderCancelled, ConsignmentCancelled and ReturnReceived. </figcaption>
</figure>

**Target table**

<figure markdown>
  ![canc](assets/order_data__online__old_lifecycle__consignment_cancelled__result.png){: style="width:800px"}
  <figcaption>Affected positions marked as cancelled (position_cancelled_ts, flags and amount columns filled accordingly).</figcaption>
</figure>

<br>

##### (2) OrderCancelled event available

*Counterpart to receipt cancellation/ "Bonstorno" in the offline area*

**Source data**

<figure markdown>
  ![canc](assets/order_data__online__old_lifecycle__order_cancelled.png){: style="width:800px"}
  <figcaption>The screenshot shows the relevant columns from the events OrderCreated, OrderCancelled, ConsignmentCancelled and ReturnReceived. </figcaption>
</figure>

**Target table**

<figure markdown>
  ![canc](assets/order_data__online__old_lifecycle__order_cancelled__result.png){: style="width:800px"}
  <figcaption>Whole order marked as cancelled. Timestamps, flags and amounts set accordingly.</figcaption>
</figure>

<br>
<br>

####  Kafka online data (new lifecycle)

##### (1) ConsignmentCancelled event available

*Counterpart to position cancellation/ "Sofort-/Zeilenstorno" in the offline area*

**Source data**

<figure markdown>
  ![canc](assets/order_data__online__new_lifecycle__consignment_cancelled.png){: style="width:800px"}
  <figcaption>The screenshot shows the relevant columns from the events OrderCreated, OrderCancelled, ConsignmentCancelledByLogistics and ReturnReceived. </figcaption>
</figure>

**Target table**

<figure markdown>
  ![canc](assets/order_data__online__new_lifecycle__consignment_cancelled__result.png){: style="width:800px"}
  <figcaption>Affected positions marked as cancelled (position_cancelled_ts, flags and amount columns filled accordingly).</figcaption>
</figure>

<br>

##### (2) OrderCancelled event available

*Counterpart to receipt cancellation/ "Bonstorno" in the offline area*

**Source data**

<figure markdown>
  ![canc](assets/order_data__online__new_lifecycle__order_cancelled.png){: style="width:800px"}
  <figcaption>The screenshot shows the relevant columns from the events OrderCreated, OrderCancelled, ConsignmentCancelled and ReturnReceived. </figcaption>
</figure>

**Target table**

<figure markdown>
  ![canc](assets/order_data__online__new_lifecycle__order_cancelled__result.png){: style="width:800px"}
  <figcaption>Whole order marked as cancelled. Timestamps, flags and amounts set accordingly.</figcaption>
</figure>

<br>
<br>

### Returns and cancellations

*Offline*

Due to the fact that the reference to the original position cannot always/only rarely be established for offline returns and their cancellations (as the corresponding information is not available in the raw data), both returns positions and cancelled returns positions are displayed as separate rows in the target table. Although this does not correspond to the handling of sales and cancellations (here the references to receipts and positions are always given, which is why a join and corresponding flags are possible), it is not possible otherwise anyway due to the lack of information. Filling `is_position_fully_returned` or `is_order_fully_returned` flags is neither useful nor possible for the reasons mentioned with regards to offline data (in these cases the column value will be `null`). If returns positions are cancelled again, these positions are marked accordingly with `is_position_fully_cancelled_flg`.

In the rare cases in which the reference receipt is known (source field `rechnung_original_bon_nr`), its receipt number is written as `return_id`. If this is not known, the `return_id` corresponds to the `order_id`.

*Online*

In contrast to the offline sector, the references between sales and returns are always present in the online sector. In this case, however, there are no cancellations of returns. In the interests of consistency, returns are also shown as separate lines in the online data.

<br>

####  DB2 offline data (`dl_dwh__receipt_data`)

**(1) Simple returns position, no receipt reference ("Bonstorno") available**

*Source data*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__returned_position.png){: style="width:800px"}
  <figcaption>First position is a return of an earlier receipt. Original receipt number is known, but in an unexpected format.</figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__returned_position__result.png){: style="width:800px"}
  <figcaption>Returns positions are mapped in separate lines. The returns flags cannot be filled adequately for offline data due to incomplete information on reference receipts/positions.</figcaption>
</figure>

<br>

**(2) Returns positions and related cancellations on the same receipt, no receipt reference ("Bonstorno") available**

*Source data*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__returned_position_2.png){: style="width:800px"}
  <figcaption>Two of the returns positions get cancelled on the same receipt (additionally there is a cancellation of a sales position).</figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__returned_position_2__result.png){: style="width:800px"}
  <figcaption>Returns positions are mapped in separate lines. The returns flags cannot be filled adequately for offline data due to incomplete information on reference receipts/positions. Cancelled returns positions are marked with `is_position_fully_cancelled_flg`.</figcaption>
</figure>

<br>

**(3) Returns positions and related cancellations on different receipts ("Bonstorno")**

*Source data*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__returned_position_3.png){: style="width:800px"}
  <figcaption>On the first receipt, all positions except the last one are immediately cancelled. The last position is then also cancelled by the receipt cancellation.</figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__returned_position_3__result.png){: style="width:800px"}
  <figcaption>Second receipt cancels the first one in its entirety. `cancellations_return` on the second receipt is the opposite of `cancellations_normal` on the first receipt and does not have to be shown separately.</figcaption>
</figure>

<br>

**(4) Returns positions and related cancellations on different receipts ("Bonstorno")**

*Source data*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__returned_position_4.png){: style="width:800px"}
  <figcaption>The first receipt is cancelled by a receipt cancellation using the second receipt.</figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__offline__receipt_data__returned_position_4__result.png){: style="width:800px"}
  <figcaption>Both the original and the cancellation receipt are marked as cancelled.</figcaption>
</figure>

<br>
<br>

#### Kafka offline data (`dl_kafka__posreceipt_event`)

**(1) Simple returns position, no receipt reference ("Bonstorno") available**

*Source data*

<figure markdown>
  ![canc](assets/order_data__offline__posreceipt_event__returned_position.png){: style="width:800px"}
  <figcaption>First position is a return of an earlier receipt. Original receipt number is known, but in an unexpected format.</figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__offline__posreceipt_event__returned_position__result.png){: style="width:800px"}
  <figcaption>Returns positions are mapped in separate lines. The returns flags cannot be filled adequately for offline data due to incomplete information on reference receipts/positions.</figcaption>
</figure>

<br>

**(2) Returns positions and related cancellations on the same receipt, no receipt reference ("Bonstorno") available**

*Source data*

<figure markdown>
  ![canc](assets/order_data__offline__posreceipt_event__returned_position_2.png){: style="width:800px"}
  <figcaption>The returns position get cancelled on the same receipt.</figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__offline__posreceipt_event__returned_position_2__result.png){: style="width:800px"}
  <figcaption>Returns positions are mapped in separate lines. The returns flags cannot be filled adequately for offline data due to incomplete information on reference receipts/positions. Cancelled returns positions are marked with `is_position_fully_cancelled_flg`.</figcaption>
</figure>

<br>

**(3) Returns positions and related cancellations on different receipts ("Bonstorno")**

*Source data*

<figure markdown>
  ![canc](assets/order_data__offline__posreceipt_event__returned_position_3.png){: style="width:800px"}
  <figcaption></figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__offline__posreceipt_event__returned_position_3__result.png){: style="width:800px"}
  <figcaption>Second receipt cancels the first one in its entirety.</figcaption>
</figure>

<br>
<br>

#### Kafka online data (old lifecycle)

**(1) Return of a partial consignment/ delivery**

*Source data*

<figure markdown>
  ![canc](assets/order_data__online__old_lifecycle__return_received.png){: style="width:800px"}
  <figcaption>First position was returned.</figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__online__old_lifecycle__return_received__result.png){: style="width:800px"}
  <figcaption>Returns positions are mapped in separate lines. The returns flags are also filled adequately for online data.</figcaption>
</figure>

<br>

**(2) Return of a complete order**

*Source data*

<figure markdown>
  ![canc](assets/order_data__online__old_lifecycle__return_received_2.png){: style="width:800px"}
  <figcaption>The complete order was returned.</figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__online__old_lifecycle__return_received_2__result.png){: style="width:800px"}
  <figcaption>Returns positions are mapped in separate lines. The returns flags are also filled adequately for online data.</figcaption>
</figure>

<br>
<br>

#### Kafka online data (new lifecycle)

**(1) Return of a partial consignment/ delivery**

*Source data*

<figure markdown>
  ![canc](assets/order_data__online__new_lifecycle__return_received.png){: style="width:800px"}
  <figcaption>First position was returned.</figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__online__new_lifecycle__return_received__result.png){: style="width:800px"}
  <figcaption>Returns positions are mapped in separate lines. The returns flags are also filled adequately for online data.</figcaption>
</figure>

<br>

**(2) Return of a complete order**

*Source data*

<figure markdown>
  ![canc](assets/order_data__online__new_lifecycle__return_received_2.png){: style="width:800px"}
  <figcaption>The complete order was returned.</figcaption>
</figure>

*Target table*

<figure markdown>
  ![canc](assets/order_data__online__new_lifecycle__return_received_2__result.png){: style="width:800px"}
  <figcaption>Returns positions are mapped in separate lines. The returns flags are also filled adequately for online data.</figcaption>
</figure>

<br>
- - - - - - - - - -
<br>

??? note "Example order_ids and query used to select the source data for `dl_dwh__receipt_data`"

    ``` sql
    /*
    Example orders used above:
    
    Sales and cancellations
    '0001101000000000000000673202001021221002'                                               -- Bonreferenz nicht vorhanden, Positionsreferenz vorhanden, Storno auf gleichem Bon
    '0001101000000000000000879202005181651002', '0001101000000000000000878202005181649002'   -- Bonreferenz vorhanden, Positionsreferenz vorhanden, Storno auf anderem Bon
    '0001101000000000000000413202001201452002', '0001101000000000000000414202001201455002'   -- Bonreferenz vorhanden, Positionsreferenz nicht vorhanden, Storno auf anderem Bon
    '0001101000000000000000150202112091756002'                                               -- Bonreferenz nicht vorhanden, Positionsreferenz nicht vorhanden (Referenz nur auf Sales-Position ersichtlich), Storno auf gleichem Bon
    
    Returns and cancellations
    '0366102000000000000000026202001271258002'
    '0009101000000000000000654202211031521181'
    '0536101000000000000000503202006241659180', '0536101000000000000000505202006241713180'
    '0330101000000000000000013202007091113002', '0330101000000000000000016202007091119002'
    */


    select
        lpad(r.filiale_nr, 4, '0') || lpad(r.kasse_nr, 3, '0') || lpad(replace(right(r.bon_nr, 18), ' ', '0'), 18, '0')
        || replace(to_varchar(r.bon_von_zeitstempel, 'YYYYMMDDHH24.MI'), '.') || lpad(s.company_nr, 3, '0') as order_id
        , case 
            when (r.beleg_status  = 5 and r.bonstorno_typ = 0 and r.bonposstorno_typ in (0,4,6) and cast(r.artikel_menge as number(5,0)) > 0)                           -- Spende als Einzahlung/Aufrunden, Verkaufsposition
                or (r.beleg_status = 2 and r.bonstorno_typ = 1 and r.bonposstorno_typ in (0,4,6) and cast(r.artikel_menge as number(5,0)) > 0) then 'SALES_POSITIONS'   -- Bonstorno Originalbon
            when (r.beleg_status = 2 AND r.bonstorno_typ = 2 AND cast(r.artikel_menge as number(5,0)) < 0)                                                              -- Bonstorno Stornobon
                or (r.beleg_status = 5 AND r.bonstorno_typ = 0 AND r.bonposstorno_typ IN (2,3,5) AND cast(r.artikel_menge as number(5,0)) < 0)
                or (r.beleg_status = 2 AND r.bonstorno_typ = 1 AND r.bonposstorno_typ IN (2,3,5) AND cast(r.artikel_menge as number(5,0)) < 0) then 'CANCELLATIONS_NORMAL'
            when (r.beleg_status = 2 AND r.bonstorno_typ = 2 AND cast(r.artikel_menge as number(5,0)) > 0)                                                              -- Bonstorno Stornobon (mit Retoure)
                or (r.beleg_status = 5 AND r.bonstorno_typ = 0 AND r.bonposstorno_typ IN (2,3,5) AND cast(r.artikel_menge as number(5,0)) > 0)
                or (r.beleg_status = 2 AND r.bonstorno_typ = 1 AND r.bonposstorno_typ IN (2,3,5) AND cast(r.artikel_menge as number(5,0)) > 0) then 'CANCELLATIONS_RETURN'
            when (r.beleg_status = 5 and r.bonstorno_typ = 0 AND r.bonposstorno_typ IN (0,4,6) AND cast(r.artikel_menge as number(5,0)) < 0)                            -- Retourenposition
                or (r.beleg_status = 2 and r.bonstorno_typ = 1 AND r.bonposstorno_typ IN (0,4,6) AND cast(r.artikel_menge as number(5,0)) < 0) then 'RETURNS_POSITIONS'
        end as record_typ
        , r.filiale_nr
        , r.kasse_nr
        , r.bon_nr
        , r.verkaufsdatum
        , r.land_nr
        , r.position_nr
        , r.bonstorno_filiale_nr
        , r.bonstorno_kasse_nr
        , r.bonstorno_bon_nr
        , r.bonposstorno_pos_nr
        , ro.rechnung_original_bon_nr
        , r.wert_brutto
        , r.wert_netto
    from stg_prd.dwh.receipt_data r
    left outer join cdw_com_prd.organization.store as s
        on r.land_nr = s.country_nr
        and r.filiale_nr = s.store_nr
        and r.bon_von_zeitstempel::date >= s.store_version_start and r.bon_von_zeitstempel::date < s.store_version_end
    left outer join stg_prd.dwh.receipt_data_ref_orig_bon_nr ro  -- rechnung_original_bon_nr (Referenz zum Ursprungsbon, falls bekannt)
        on r.filiale_id = ro.filiale_id
        and r.kasse_nr = ro.kasse_nr
        and r.bon_nr = ro.bon_nr
        and r.bon_von_zeitstempel = ro.bon_von_zeitstempel
        and r.position_nr = ro.position_nr
    where
        r.umsatztag >= '2020-01-01'    
        and r.umsatztag < '2023-02-01'
        --
        and r.filiale_nr = 330
        and r.kasse_nr = 101
        and r.bon_nr in (13,16)
        and r.verkaufsdatum = '2020-07-09'
        and r.land_nr = 3
    order by bon_nr, position_nr
    ;
    ```


??? note "Example order_ids and query used to select the source data for `dl_kafka__posreceipt_event`"

    ``` sql
    /*
    Example orders used above:

    Sales and cancellations
    '0109106000000000000000067202302021341002'                                               -- Bonreferenz nicht vorhanden, Positionsreferenz vorhanden, Storno auf gleichem Bon
    '0001102300000000000000024202405251140111', '0001102100000000000000023202405251137111'   -- Bonreferenz vorhanden, Positionsreferenz vorhanden, Storno auf anderem Bon
    '0560102000000000000000654202308152049180', '0560102000000000000000653202308152047180'   -- Bonreferenz vorhanden, Positionsreferenz nicht vorhanden, Storno auf anderem Bon

    Returns and cancellations
    '0211102000000000000000078202311061514002'                                               -- Einfache Retour
    '0211102000000000000000078202311061514002'                                               -- Storno auf gleichem Bon
    '0535101000000000000000887202302021702180', '0535101000000000000000888202302021703180'   -- Storno auf anderem Bon
    */
    select
        case
            when (oe.receipt_status = 5
                    and oe.cancellation_typ = 0
                    and oe.cancellation_position_typ in (0,4,6)
                    and oe.position_qty * oe.position_sign * oe.head_sign > 0)
                or (oe.receipt_status = 2
                    and oe.cancellation_typ = 1
                    and oe.cancellation_position_typ in (0,4,6)
                    and oe.position_qty * oe.position_sign * oe.head_sign > 0) then 'SALES_POSITIONS'
            when (oe.receipt_status = 2
                    and oe.cancellation_typ = 2
                    and oe.position_qty * oe.position_sign * oe.head_sign < 0)
                or (oe.receipt_status = 5
                    and oe.cancellation_typ = 0
                    and oe.cancellation_position_typ in (2,3,5)
                    and oe.position_qty * oe.position_sign * oe.head_sign < 0)
                or (oe.receipt_status = 2
                    and oe.cancellation_typ = 1
                    and oe.cancellation_position_typ in (2,3,5)
                    and oe.position_qty * oe.position_sign * oe.head_sign < 0) then 'CANCELLATIONS_NORMAL'
            when (oe.receipt_status = 2
                    and oe.cancellation_typ = 2
                    and oe.position_qty * oe.position_sign * oe.head_sign > 0)
                or (oe.receipt_status = 5
                    and oe.cancellation_typ = 0
                    and oe.cancellation_position_typ in (2,3,5)
                    and oe.position_qty * oe.position_sign * oe.head_sign > 0)
                or (oe.receipt_status = 2
                    and oe.cancellation_typ = 1
                    and oe.cancellation_position_typ in (2,3,5)
                    and oe.position_qty * oe.position_sign * oe.head_sign > 0) then 'CANCELLATIONS_RETURN'
            when (oe.receipt_status = 5
                    and oe.cancellation_typ = 0
                    and oe.cancellation_position_typ in (0,4,6)
                    and oe.position_qty * oe.position_sign * oe.head_sign < 0)
                or (oe.receipt_status = 2
                    and oe.cancellation_typ = 1
                    and oe.cancellation_position_typ in (0,4,6)
                    and oe.position_qty * oe.position_sign * oe.head_sign < 0) then 'RETURNS_POSITIONS'
        end as record_typ
        , order_id
        , position_no
        , event_date
        , cancellation_receipt_no
        , cancellation_position_no
        , ref_bon_nr  -- returns
        , position_gross_amt * oe.position_sign * oe.head_sign as gross_amt
    from dl_qa.kafka.`dl_kafka__posreceipt_event` oe
    where
        order_id in ('')
    order by order_id, position_no
    ;
    ```


??? note "Example order_ids and query used to select the source data for online order data (old order lifecycle)"

    ``` sql
    /*
    Example orders used above:

    Sales and cancellations
    'DGLDE0007813905'           -- ConsignmentCancelled
    'DGLDE0018403476'           -- OrderCancelled

    Returns and cancellations
    'DGLDE0012341214'           -- Return of a single consignment
    'DGLDE0008087864'           -- Return of a complete order
    */
    select 
        ocr.order_id as OrderCreated_order_id
        , ocr.position_no as OrderCreated_position_no
        , ocr.position_amount_minor_units as OrderCreated_position_gross_amt
        , oca.order_status as OrderCancelled_order_status
        , oca.event_date as OrderCancelled_event_date
        , cc.order_status as ConsignmentCancelled_order_status
        , cc.cancellation_date as ConsignmentCancelled_cancellation_date
        , rro.order_status as ReturnReceived_order_status
        , rro.event_date as ReturnReceived_event_date
    from dl_qa.kafka.dl_kafka__order_event_epp_order_created ocr
    left join dl_qa.kafka.dl_kafka__order_event_epp_order_cancelled oca
        on ocr.order_id = oca.order_id
    left join dl_qa.kafka.dl_kafka__order_event_epp_consignment_cancelled cc
        on ocr.order_id = cc.order_id
        and ocr.position_no = cc.position_no
    left join dl_qa.kafka.dl_kafka__order_event_epp_return_received_old_lifecycle rro
        on ocr.order_id = rro.order_id
        and ocr.position_no = rro.position_no
    where ocr.order_id = ''
    order by ocr.order_id, ocr.position_no
    ;
    ```


??? note "Example order_ids and query used to select the source data for online order data (new order lifecycle)"

    ``` sql
    /*
    Example orders used above:

    Sales and cancellations
    'DGLDE0030574820'           -- ConsignmentCancelled
    'DGLNL0013616043'           -- OrderCancelled

    Returns and cancellations
    'DGLDE0032640872'           -- Return of a single consignment
    'DGLDE0037666709'           -- Return of a complete order
    */
    select 
        ocr.order_id as OrderCreated_order_id
        , ocr.position_no as OrderCreated_position_no
        , ocr.position_amount_minor_units as OrderCreated_position_gross_amt
        , oca.order_status as OrderCancelledBy_order_status
        , oca.event_date as OrderCancelled_event_date
        , cc.order_status as OrderCancelledByLogistics_order_status
        , cc.cancelled_at as OrderCancelledByLogistics_cancellation_date
        , rro.order_status as ReturnReceived_order_status
        , rro.event_date as ReturnReceived_event_date
    from dl_qa.kafka.dl_kafka__order_event_epp_order_created ocr
    left join dl_qa.kafka.dl_kafka__order_event_epp_order_cancelled oca
        on ocr.order_id = oca.order_id
    left join dl_qa.kafka.dl_kafka__order_event_epp_consignment_cancelled_by_logistics cc
        on ocr.order_id = cc.order_id
        and ocr.position_no = cc.position_no
    left join dl_qa.kafka.dl_kafka__order_event_epp_return_received_new_lifecycle rro
        on ocr.order_id = rro.order_id
        and ocr.position_no = rro.position_no
    where ocr.order_id = ''
    order by ocr.order_id, ocr.position_no
    ;
    ```
