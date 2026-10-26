// City and province for a church in the CRM (founder 2026-10-17: 'can we filter churches in crm with city and provinces
// … so that we know the regions our sales rep will be servicing'). Read from what the lead already has: a town or
// suburb we know (Protea Glen → Johannesburg, Gauteng), a province written in the address, then the postcode. A city
// is the metro or main town a rep would drive to; suburbs and townships stay in the lead's Town. Anything read here is
// a best guess the rep can correct on the lead.

export const PROVINCES = ["Gauteng", "KwaZulu-Natal", "Western Cape", "Eastern Cape", "Limpopo", "Mpumalanga", "North West", "Free State", "Northern Cape"];

const GP = "Gauteng", KZN = "KwaZulu-Natal", WC = "Western Cape", EC = "Eastern Cape", LP = "Limpopo", MP = "Mpumalanga", NW = "North West", FS = "Free State", NC = "Northern Cape";

// city → [province, places that belong to it]
const CITIES = [
  ["Johannesburg", GP, "johannesburg,joburg,jozi,jhb,soweto,sandton,randburg,roodepoort,alexandra,alex,diepsloot,lenasia,orange farm,midrand,fourways,protea glen,protea north,diepkloof,orlando,orlando east,orlando west,meadowlands,dobsonville,pimville,naledi,jabulani,zola,chiawelo,braamfontein,hillbrow,yeoville,rosebank,melville,cosmo city,ennerdale,eldorado park,kliptown,northcliff,bryanston,rivonia,ivory park,rabie ridge,emdeni,mofolo,dube,moroka,senaoane,tladi,mapetla,phiri,molapo,zondi,klipspruit,doornkop,braamfischerville,snake park,bram fischerville,berea,doornfontein,mayfair,fordsburg,crown mines,booysens,turffontein,rosettenville,mondeor,kibler park,lawley,finetown,poortjie,weiler's farm,vlakfontein,zandspruit,honeydew,florida,constantia kloof,weltevredenpark,little falls,wilro park,tshepisong,zuurbekom,slovoville,lufhereng,protea south,protea north,bosmont,riverlea,newclare,westbury,coronationville,triomf,sophiatown,greenside,parkhurst,norwood,orange grove,houghton,killarney,bez valley,kensington,malvern,jeppestown,south hills,glenvista,bassonia,mulbarton,oakdale,naturena,eikenhof"],
  ["Ekurhuleni", GP, "ekurhuleni,east rand,tembisa,kempton park,germiston,boksburg,benoni,brakpan,springs,alberton,edenvale,katlehong,thokoza,tokoza,vosloorus,daveyton,etwatwa,kwathema,tsakane,duduza,nigel,olifantsfontein,primrose,bedfordview,greenstone hill,greenstone,kwa-thema,kwa thema,birchleigh,norkem park,birch acres,esselen park,ebony park,winnie mandela,clayville,mayibuye,olifantsfontein,dunnottar,putfontein,reiger park,actonville,wattville,mabuya park,palm ridge,eden park,phumulani,zonkizizwe,thinasonke,langaville,geluksdal,dukathole,kathorus,isithame"],
  ["Pretoria", GP, "pretoria,tshwane,centurion,mamelodi,soshanguve,atteridgeville,ga-rankuwa,garankuwa,mabopane,hammanskraal,winterveld,winterveldt,laudium,eersterust,akasia,olievenhoutbosch,garsfontein,hatfield,arcadia,sunnyside,silverton,pretoria north,wonderboom,montana,sinoville,annlin,karenpark,rosslyn,temba,kudube,stinkwater,refilwe,cullinan,rayton,ekangala,bronkhorstspruit,irene,eldoraigne,lyttelton,valhalla,saulsville,lotus gardens,danville,elandspoort,pretoria west,capital park,gezina,villieria,queenswood,menlo park,waterkloof,faerie glen,moreleta park,lynnwood,brooklyn,muckleneuk,salvokop,marabastad,nellmapius,olympus,equestria,the reeds,rooihuiskraal,heuweloord,kosmosdal,mooikloof,zwavelpoort,shere,pienaarspoort,rethabiseng,mandela village"],
  ["West Rand", GP, "west rand,krugersdorp,randfontein,westonaria,kagiso,mohlakeng,munsieville,bekkersdal,toekomsrus,carletonville,khutsong,fochville,kokosi,azaadville,mogale city,muldersdrift,magaliesburg,simunye,glenharvie,wedela"],
  ["Vaal", GP, "vaal,vereeniging,vanderbijlpark,sebokeng,evaton,sharpeville,boipatong,bophelong,meyerton,three rivers,vaalpark,tshepiso,sicelo,lakeside,palm springs,rust-ter-vaal,henley on klip,de deur,heidelberg,ratanda,vaal marina,emfuleni,midvaal,sedibeng"],
  ["Durban", KZN, "durban,ethekwini,umlazi,kwamashu,inanda,pinetown,chatsworth,phoenix,ntuzuma,clermont,kwadabeka,amanzimtoti,umhlanga,westville,lamontville,chesterville,hammarsdale,queensburgh,isipingo,folweni,umbumbulu,verulam,tongaat,newlands west,newlands east,mariannhill,kwandengezi,kloof,hillcrest,berea durban,glenwood,morningside,musgrave,overport,sydenham,reservoir hills,bluff,wentworth,merebank,montclair,woodlands,yellowwood park,kingsburgh,illovo,umkomaas,cato manor,cato crest,kwamakhutha,embo,molweni,inchanga,shallcross,mobeni,bayview,effingham,redhill,durban north,la lucia,mount edgecombe,ottawa,waterloo"],
  ["Pietermaritzburg", KZN, "pietermaritzburg,maritzburg,msunduzi,edendale,imbali,sobantu,northdale,ashdown,hilton,howick,mpophomeni,plessislaer,willowton,scottsville,pelham,copesville"],
  ["Richards Bay", KZN, "richards bay,empangeni,esikhawini,ngwelezane,umhlathuze,mtunzini,meerensee,brackenham,arboretum"],
  ["Newcastle", KZN, "newcastle,madadeni,osizweni,blaauwbosch,dannhauser,utrecht"],
  ["Ladysmith", KZN, "ladysmith,ezakheni,steadville,emnambithi,colenso,estcourt,wembezi,bergville"],
  ["Port Shepstone", KZN, "port shepstone,margate,shelly beach,uvongo,ramsgate,hibberdene,umzinto,scottburgh,pennington,izotsha,gamalakhe,ugu,park rynie"],
  ["KwaDukuza", KZN, "kwadukuza,stanger,ballito,salt rock,shakaskraal,darnall,mandeni,ilembe,groutville,tinley manor"],
  ["Vryheid", KZN, "vryheid,ulundi,nongoma,paulpietersburg,bhekuzulu"],
  ["Cape Town", WC, "cape town,kaapstad,khayelitsha,mitchells plain,mitchell's plain,gugulethu,guguletu,nyanga,langa,philippi,delft,bellville,athlone,mfuleni,kraaifontein,durbanville,parow,goodwood,elsies river,elsie's river,bishop lavis,manenberg,hanover park,somerset west,blue downs,kuils river,kuilsriver,dunoon,milnerton,table view,bloubergstrand,atlantis,fish hoek,muizenberg,retreat,grassy park,lavender hill,steenberg,wynberg,claremont,rondebosch,observatory,woodstock,salt river,sea point,green point,camps bay,hout bay,imizamo yethu,masiphumelele,ocean view,kalk bay,simon's town,simonstown,tokai,bergvliet,plumstead,ottery,lansdowne,crawford,rylands,gatesville,heideveld,bonteheuwel,matroosfontein,ravensmead,belhar,eerste river,macassar,gordon's bay,gordons bay,brackenfell,scottsdene,wallacedene,bloekombos,joe slovo park,du noon,mamre,pella,bothasig,edgemead,monte vista,pinelands,thornton,epping,maitland,brooklyn cape town,pinati,montana cape town,samora machel,marikana cape town,lwandle,nomzamo,sir lowry's pass,strand"],
  ["Stellenbosch", WC, "stellenbosch,kayamandi,cloetesville,idas valley,franschhoek,klapmuts,jamestown,kylemore,pniel"],
  ["Paarl", WC, "paarl,mbekweni,wellington,drakenstein,huguenot,dal josafat,simondium"],
  ["George", WC, "george,thembalethu,pacaltsdorp,blanco,wilderness,uniondale,conville,rosedale george"],
  ["Mossel Bay", WC, "mossel bay,kwanonqaba,dana bay,hartenbos,great brak river,klein brak"],
  ["Knysna", WC, "knysna,sedgefield,plettenberg bay,kwanokuthula,bossiesgif"],
  ["Worcester", WC, "worcester,zwelethemba,rawsonville,de doorns,touws river,breede valley"],
  ["Oudtshoorn", WC, "oudtshoorn,bongolethu,dysselsdorp,calitzdorp,ladismith,prince albert"],
  ["Gqeberha", EC, "gqeberha,port elizabeth,nelson mandela bay,motherwell,new brighton,kwazakhele,zwide,ibhayi,uitenhage,kariega,despatch,kwanobuhle,bethelsdorp,walmer,summerstrand,humewood,newton park,korsten,schauderville,helenvale,northern areas,missionvale,booysen park,kwadwesi,veeplaas,chatty,colchester,blue horizon bay,greenbushes"],
  ["East London", EC, "east london,mdantsane,duncan village,buffalo city,gonubie,beacon bay,nahoon,vincent,quigney,southernwood,cambridge east london,scenery park,potsdam,newlands east london,nompumelelo,amalinda"],
  ["Mthatha", EC, "mthatha,umtata,ngangelizwe,mqanduli,libode,ngqeleni,tsolo,qumbu"],
  ["Komani", EC, "komani,queenstown,ezibeleni,mlungisi,whittlesea,sada,cofimvaba"],
  ["Sterkspruit", EC, "sterkspruit,senqu,lady grey,barkly east,herschel"],
  ["Makhanda", EC, "makhanda,grahamstown,joza,rhini,alicedale"],
  ["Qonce", EC, "qonce,king william's town,king williams town,kwt,zwelitsha,dimbaza,bhisho,bisho,ginsberg"],
  ["Port Alfred", EC, "port alfred,kenton-on-sea,kenton on sea,bathurst,nemato,ndlambe"],
  ["Butterworth", EC, "butterworth,gcuwa,idutywa,dutywa,centane,ngqamakhwe"],
  ["Jeffreys Bay", EC, "jeffreys bay,jeffrey's bay,humansdorp,kouga,hankey,patensie,st francis bay,kruisfontein"],
  ["Polokwane", LP, "polokwane,pietersburg,seshego,mankweng,turfloop,lebowakgomo,moletjie,ga-mothapo,westenburg,flora park,bendor,nirvana polokwane,ladanna"],
  ["Thohoyandou", LP, "thohoyandou,sibasa,shayandima,makwarela,vhembe,mutale,venda"],
  ["Tzaneen", LP, "tzaneen,nkowankowa,lenyenye,letsitele,haenertsburg,modjadjiskloof,duiwelskloof"],
  ["Mokopane", LP, "mokopane,potgietersrus,mahwelereng,bakenberg"],
  ["Makhado", LP, "makhado,louis trichardt,elim,waterval makhado"],
  ["Giyani", LP, "giyani,malamulele,mhala"],
  ["Lephalale", LP, "lephalale,ellisras,marapong,onverwacht"],
  ["Bela-Bela", LP, "bela-bela,bela bela,warmbaths,modimolle,nylstroom,mookgophong,naboomspruit"],
  ["Burgersfort", LP, "burgersfort,steelpoort,jane furse,groblersdal,marble hall,sekhukhune,motetema"],
  ["Musina", LP, "musina,messina,nancefield musina"],
  ["Phalaborwa", LP, "phalaborwa,namakgale,lulekani,hoedspruit"],
  ["Mbombela", MP, "mbombela,nelspruit,kanyamazane,matsulu,white river,hazyview,kabokweni,msogwaba,pienaar,nsikazi,rocky drift,karino"],
  ["eMalahleni", MP, "emalahleni,witbank,kwaguqa,lynnville,ackerville,klarinet,ogies,kriel"],
  ["Middelburg", MP, "middelburg,mhluzi,hendrina,belfast,emakhazeni"],
  ["Secunda", MP, "secunda,embalenhle,trichardt,kinross,evander,leandra,bethal,emzinoni"],
  ["Ermelo", MP, "ermelo,wesselton,carolina,chrissiesmeer,breyten"],
  ["Standerton", MP, "standerton,sakhile,volksrust,amersfoort,wakkerstroom"],
  ["eMkhondo", MP, "emkhondo,piet retief,mkhondo"],
  ["Bushbuckridge", MP, "bushbuckridge,acornhoek,thulamahashe,mkhuhlu,dwarsloop,marite"],
  ["Barberton", MP, "barberton,emjindini,kaapmuiden,malelane,komatipoort,kamaqhekeza"],
  ["Delmas", MP, "delmas,delmas west,botleng,victor khanye,eloff,sundra"], // added 2026-10-26: churches uploaded with no province
  ["KwaMhlanga", MP, "kwamhlanga,siyabuswa,kwaggafontein,moloto,thembisile hani,dr js moroka,vaalbank"],
  ["Rustenburg", NW, "rustenburg,tlhabane,boitekong,phokeng,mogwase,sun city,marikana,mooinooi,meriting,kroondal,bethanie"],
  ["Mahikeng", NW, "mahikeng,mafikeng,mmabatho,montshiwa,lomanyaneng,zeerust,lehurutshe,itsoseng,lichtenburg,coligny,delareyville,ottosdal"],
  ["Klerksdorp", NW, "klerksdorp,jouberton,stilfontein,orkney,hartbeesfontein,kanana,khuma,matlosana"],
  ["Potchefstroom", NW, "potchefstroom,ikageng,tlokwe,promosa,ventersdorp,tshing"],
  ["Brits", NW, "brits,hartbeespoort,letlhabile,oukasie,madibeng,mothutlung,majakaneng,hebron,schoemansville"],
  ["Moretele", NW, "moretele,madidi,makapanstad,mathibestad,lebotlwane,mmakaunyane,ga-motla"],
  ["Vryburg", NW, "vryburg,huhudi,taung,pudimoe,reivilo,christiana,bloemhof,schweizer-reneke"],
  ["Bloemfontein", FS, "bloemfontein,mangaung,botshabelo,thaba nchu,thaba 'nchu,heidedal,rocklands,batho,phahameng,bloemanda,kagisanong,grassland,turflaagte,fichardt park,universitas,brandwag,willows bloemfontein"],
  ["Welkom", FS, "welkom,thabong,odendaalsrus,kutlwanong,virginia,meloding,allanridge,hennenman,matjhabeng"],
  ["Kroonstad", FS, "kroonstad,maokeng,brentpark,steynsrus,edenville"],
  ["Bethlehem", FS, "bethlehem,bohlokong,clarens,fouriesburg,reitz,senekal,paul roux"],
  ["Sasolburg", FS, "sasolburg,zamdela,deneysville,oranjeville,metsimaholo"],
  ["Phuthaditjhaba", FS, "phuthaditjhaba,qwaqwa,witsieshoek,harrismith,tshiame,kestell"],
  ["Parys", FS, "parys,tumahole,vredefort,koppies,heilbron"],
  ["Kimberley", NC, "kimberley,galeshewe,sol plaatje,roodepan,ritchie,barkly west,jan kempdorp,warrenton"],
  ["Upington", NC, "upington,paballelo,keimoes,kakamas,kenhardt,groblershoop"],
  ["Kuruman", NC, "kuruman,kathu,mothibistad,postmasburg,deben,dingleton"],
  ["Springbok", NC, "springbok,namaqualand,okiep,steinkopf,port nolloth,concordia"],
  ["De Aar", NC, "de aar,colesberg,hanover,richmond nc,britstown,victoria west"],
];

/** Every city we know, by province, for choosing a rep's regions. */
export function citiesByProvince() {
  const out = Object.fromEntries(PROVINCES.map((p) => [p, []]));
  for (const [city, province] of CITIES) out[province].push(city);
  return out;
}

/** Does a lead in this city and province sit in one of these regions? "city" when a named city matches, "province" when the whole province is covered. */
export function regionMatch(regions, { city, province }) {
  if (!province) return null;
  const list = Array.isArray(regions) ? regions : [];
  if (city && list.some((r) => r?.province === province && r?.city && String(r.city).toLowerCase() === String(city).toLowerCase())) return "city";
  if (list.some((r) => r?.province === province && !r?.city)) return "province";
  return null;
}

const PLACE = new Map(); // place name → { city, province }
for (const [city, province, places] of CITIES) for (const p of places.split(",")) PLACE.set(p.trim(), { city, province });
// names that are also common words or streets ("George Street", "Strand Road"): only an exact part of the address counts
const EXACT_ONLY = new Set(["bethlehem", "george", "strand", "florida", "orlando", "phoenix", "parys", "virginia", "springs", "nigel", "delft", "langa", "brits", "elim", "vincent", "berea", "dube", "ritchie", "pella", "temba", "batho", "hebron", "marikana", "primrose", "kensington", "malvern", "brooklyn", "waterloo", "ottawa", "cambridge", "richmond", "victoria", "mayfair", "norwood", "killarney", "montana", "rosedale", "potsdam", "summerstrand", "bethanie", "colenso", "irene", "shere", "olympus", "equestria", "danville", "lakeside", "redhill", "woodlands", "reservoir hills", "bluff", "illovo", "embo", "plessislaer", "hilton", "pelham", "darnall", "chrissiesmeer", "hanover", "pienaar", "concordia", "kestell", "edenville", "promosa", "kanana", "khuma", "tshing", "deben", "meriting", "kroondal", "kriel", "ogies", "carolina", "belfast", "trichardt", "kinross", "evander", "leandra", "bethal", "volksrust", "amersfoort", "elandspoort", "valhalla", "lyttelton", "rayton", "refilwe", "cullinan", "kudube", "simunye", "wedela", "sicelo", "tshepiso", "vaal", "alex", "dukathole", "isithame", "mayibuye", "esselen park", "ebony park", "clayville", "primrose", "jabulani", "naledi", "zola", "phiri", "molapo", "zondi", "dube", "mofolo", "moroka", "tladi", "mapetla", "chiawelo", "emdeni", "lawley", "poortjie", "finetown", "vlakfontein", "newclare", "westbury", "triomf", "greenside", "parkhurst", "houghton", "bosmont", "riverlea", "honeydew", "little falls", "oakdale", "naturena", "eikenhof", "turffontein", "mondeor", "mulbarton", "glenvista", "bassonia", "fordsburg", "booysens", "crown mines", "doornfontein", "jeppestown", "south hills", "orange grove", "bez valley", "kibler park", "weltevredenpark", "wilro park", "constantia kloof", "coronationville", "sophiatown", "elim", "venda", "nirvana polokwane", "flora park", "bendor", "ladanna", "westenburg", "karino", "rocky drift", "ackerville", "klarinet", "lynnville", "conville", "blanco", "wilderness", "jamestown", "kylemore", "pniel", "huguenot", "rosettenville", "joe slovo park", "samora machel", "pinati", "thornton", "epping", "maitland", "pinelands", "monte vista", "edgemead", "bothasig", "mamre", "atlantis", "retreat", "ottery", "lansdowne", "crawford", "rylands", "gatesville", "observatory", "woodstock", "salt river", "claremont", "rondebosch", "wynberg", "plumstead", "bergvliet", "tokai", "kalk bay", "macassar", "belhar", "ravensmead", "chatty", "colchester", "korsten", "walmer", "humewood", "newton park", "nahoon", "quigney", "southernwood", "amalinda", "scenery park", "joza", "rhini", "elim", "universitas", "brandwag", "rocklands", "batho", "grassland", "turflaagte", "kagisanong", "phahameng", "heidedal", "edenvale", "primrose", "birchleigh", "germiston", "alberton", "benoni", "brakpan"]);
// the safe ones are also found inside a longer part ("12 Main Rd Tembisa", "Soweto Johannesburg")
const SEARCHABLE = [...PLACE.keys()].filter((p) => !EXACT_ONLY.has(p) && p.length >= 5).sort((a, b) => b.length - a.length);

const PROVINCE_WORDS = [
  [/\bgauteng\b/i, GP], [/\bkwa[- ]?zulu[- ]?natal\b|\bkzn\b|\bnatal\b/i, KZN], [/\bwestern cape\b|\bw\.? ?cape\b/i, WC],
  [/\beastern cape\b|\be\.? ?cape\b/i, EC], [/\blimpopo\b/i, LP], [/\bmpumalanga\b/i, MP], [/\bnorth[- ]?west\b/i, NW],
  [/\bfree state\b|\bfreestate\b|\bvrystaat\b/i, FS], [/\bnorthern cape\b|\bn\.? ?cape\b/i, NC],
];
/** "kzn", "Kwa-Zulu Natal", "gauteng " → the province's proper name; anything else → null. */
export function normalizeProvince(value) {
  const s = String(value || "").trim();
  if (!s) return null;
  const exact = PROVINCES.find((p) => p.toLowerCase() === s.toLowerCase());
  if (exact) return exact;
  for (const [re, name] of PROVINCE_WORDS) if (re.test(s)) return name;
  return null;
}

// a postcode's province, by South Africa's postcode ranges; a guess where ranges cross a border
const POSTCODES = [[1, 199, GP], [200, 399, NW], [400, 999, LP], [1000, 1399, MP], [1400, 2199, GP], [2200, 2499, MP], [2500, 2899, NW],
  [2900, 4730, KZN], [4731, 6499, EC], [6500, 8099, WC], [8100, 8999, NC], [9300, 9999, FS]];
function provinceFromPostcode(text) {
  // a postcode stands alone, or follows a place, at the end of a part: "Tembisa, 1632" or "Johannesburg 2001"
  // or ends a street line ("3358 Slovenia Street 2188"), but not a stand or erf number ("Stand 1234")
  const m = [...String(text || "").matchAll(/(?:^|,)\s*(?:[A-Za-z][A-Za-z .'-]*\s)?(\d{4})\s*(?=,|$)|[A-Za-z]{3,}\s+(\d{4})\s*(?=,|$)/g)]
    .filter((x) => !/\b(stand|erf|no|number|house|unit|plot|block|box)\s+\d{4}\s*$/i.test(x[0])).pop();
  if (!m) return null;
  const n = Number(m[1] || m[2]);
  const hit = POSTCODES.find(([a, b]) => n >= a && n <= b);
  return hit ? hit[2] : null;
}

const clean = (s) => String(s || "").toLowerCase().replace(/\([^)]*\)/g, " ").replace(/[^a-z0-9' -]+/g, " ").replace(/\s+/g, " ").trim();
// "Naledi Ext 2", "Tshepisong Phase 6", "Protea Glen 1818" → the place itself
const bare = (part) => part.replace(/\s+\d{4}$/, "").replace(/\s+(ext|extension|phase|zone|section|unit|block)\s*\d*[a-z]?$/, "").replace(/^(phase|zone|section|ext|extension)\s*\d+[a-z]?\s+/, "").trim();

/** The city a place belongs to, if we know it: "Protea Glen" → Johannesburg, Gauteng. */
export function placeRegion(place) {
  return PLACE.get(clean(place).replace(/\s+\d{4}$/, "")) || null;
}

/**
 * City and province from whatever the lead has: its town first, then its address. Each part of the address is looked
 * up whole, then the safe place names are looked for inside it; a province written in the address, and then the
 * postcode, fill in the province when no place is known.
 */
export function regionFromText(...texts) {
  let city = null, province = null;
  for (const t of texts) {
    if (city) break;
    const parts = String(t || "").split(/[,;\n]/).map(clean).filter(Boolean);
    for (const p of parts) {
      // the words after a street name are often the suburb: "01621 Sobuza Street Dube" → Dube (2026-10-26)
      const tail = p.split(/\b(?:street|st|road|rd|avenue|ave|drive|dr|crescent|cres|lane|close|way|boulevard)\b\.?/).pop().trim();
      const hit = PLACE.get(bare(p)) || PLACE.get(p.replace(/\s+\d{4}$/, "")) || (tail && tail !== p ? PLACE.get(bare(tail)) : null);
      if (hit) { city = hit.city; province = hit.province; break; }
    }
    if (city) break;
    const whole = ` ${clean(t)} `;
    for (const p of SEARCHABLE) { if (whole.includes(` ${p} `)) { const hit = PLACE.get(p); city = hit.city; province = hit.province; break; } }
  }
  if (!province) for (const t of texts) { province = normalizeProvince(t); if (province) break; }
  if (!province) for (const t of texts) { province = provinceFromPostcode(t); if (province) break; }
  return { city, province };
}
