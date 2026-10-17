-- Read again the leads the first pass could not place: more towns and suburbs are known now (Tshepisong, Zuurbekom,
-- Greenstone Hill, KwaThema, "Naledi Ext 2", Sterkspruit) and a postcode after a street line counts.
update sales_leads set region_read_at = null where province is null and region_read_at is not null;
