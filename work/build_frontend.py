"""Exercice 13 (bis) : frontend global météo (temps réel, historique, saisonnier, comparaisons, anomalies).

Lit HDFS (/hdfs-data/{pays}/{ville}/...) et écrit UNE page HTML autonome : work/frontend/index.html
(à ouvrir par double-clic sous Windows : kafka-meteo\\kafka-meteo\\work\\frontend\\index.html).

  python build_frontend.py                 # génère la page une fois
  python build_frontend.py --watch 30      # la régénère toutes les 30 s (la page se recharge toute seule)
"""
import argparse
import collections
import datetime
import json
import os
import time

import hdfs_io

SORTIE = os.environ.get("FRONTEND_DIR", "/home/jovyan/work/frontend")


def jsonl(chemin):
    lignes = []
    for l in hdfs_io.lire_texte(chemin).splitlines():
        l = l.strip()
        if l:
            try:
                lignes.append(json.loads(l))
            except ValueError:
                pass
    return lignes


def mensuel(jours):
    """Historique journalier -> une ligne par mois (légère pour la page)."""
    par_mois = collections.defaultdict(list)
    for j in jours:
        if j.get("date"):
            par_mois[j["date"][:7]].append(j)
    sortie = []
    for mois, l in sorted(par_mois.items()):
        def moy(k):
            v = [x[k] for x in l if x.get(k) is not None]
            return round(sum(v) / len(v), 2) if v else None
        def mx(k):
            v = [x[k] for x in l if x.get(k) is not None]
            return max(v) if v else None
        sortie.append({"mois": mois, "temp_mean": moy("temp_mean"), "temp_max": mx("temp_max"),
                       "wind_mean": moy("wind_max"), "gust_max": mx("gust_max"),
                       "precip": round(sum(x.get("precip") or 0 for x in l), 1)})
    return sortie


def collecter():
    villes = []
    for pays in hdfs_io.lister("/hdfs-data"):
        for ville in hdfs_io.lister(f"/hdfs-data/{pays}"):
            base = f"/hdfs-data/{pays}/{ville}"
            contenu = hdfs_io.lister(base)
            v = {"country": pays, "city": ville}
            vus, mesures = set(), []
            for m in jsonl(f"{base}/alerts.json"):
                cle = m.get("event_time")
                if cle and cle not in vus:
                    vus.add(cle)
                    mesures.append(m)
            v["realtime"] = sorted(mesures, key=lambda m: m["event_time"])[-500:]
            v["monthly"] = mensuel(jsonl(f"{base}/weather_history_raw/history.json"))
            rec = jsonl(f"{base}/weather_records/records.json")
            v["records"] = rec[0] if rec else None
            v["profile"] = sorted(jsonl(f"{base}/seasonal_profile/profile.json"), key=lambda r: r["month"])
            annees = sorted(hdfs_io.lister(f"{base}/seasonal_profile_enriched"))
            v["enriched"] = sorted(jsonl(f"{base}/seasonal_profile_enriched/{annees[-1]}/profile.json"),
                                   key=lambda r: r["month"]) if annees else []
            v["validation"] = (jsonl(f"{base}/seasonal_profile_enriched/{annees[-1]}/validation.json") or [None])[0] if annees else None
            anomalies = []
            for an in hdfs_io.lister(f"{base}/anomalies"):
                for mois in hdfs_io.lister(f"{base}/anomalies/{an}"):
                    anomalies += jsonl(f"{base}/anomalies/{an}/{mois}/anomalies.json")
            v["anomalies"] = sorted(anomalies, key=lambda a: a.get("event_time") or "")[-300:]
            if contenu:
                villes.append(v)
    return {"generated": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"), "cities": villes}


def generer(refresh=None):
    donnees = collecter()
    html = PAGE.replace("__DATA__", json.dumps(donnees, ensure_ascii=False).replace("</", "<\\/"))
    html = html.replace("__REFRESH__", f'<meta http-equiv="refresh" content="{refresh}">' if refresh else "")
    os.makedirs(SORTIE, exist_ok=True)
    chemin = os.path.join(SORTIE, "index.html")
    with open(chemin, "w", encoding="utf-8") as f:
        f.write(html)
    return chemin, donnees


PAGE = r"""<!DOCTYPE html>
<html lang="fr"><head><meta charset="utf-8">__REFRESH__
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Météo – tableau de bord global</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
<style>
:root{--bg:#f5f7fa;--card:#fff;--ink:#1d2733;--mute:#66758a;--line:#dde3ea;--b:#2b6cb0;--o:#dd6b20;--r:#c53030;--g:#2f855a}
*{box-sizing:border-box}body{margin:0;font:15px/1.45 system-ui,Segoe UI,Arial,sans-serif;background:var(--bg);color:var(--ink)}
header{background:#1a365d;color:#fff;padding:14px 24px;display:flex;flex-wrap:wrap;gap:16px;align-items:center}
header h1{margin:0;font-size:20px;flex:1}header small{opacity:.8}
select{padding:6px 10px;border-radius:6px;border:1px solid var(--line);font-size:14px}
nav{display:flex;gap:4px;padding:10px 24px 0;border-bottom:1px solid var(--line);background:#fff;flex-wrap:wrap}
nav button{border:0;background:none;padding:10px 16px;font-size:14px;cursor:pointer;color:var(--mute);border-bottom:3px solid transparent}
nav button.on{color:var(--b);border-color:var(--b);font-weight:600}
main{padding:20px 24px;max-width:1200px;margin:auto}
.grid{display:grid;gap:16px;grid-template-columns:repeat(auto-fit,minmax(340px,1fr))}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px}
.card h2{margin:0 0 10px;font-size:15px}.kpis{display:grid;gap:12px;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));margin-bottom:16px}
.kpi{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:12px 14px}.kpi b{display:block;font-size:26px}.kpi span{color:var(--mute);font-size:13px}
.badge{display:inline-block;padding:2px 9px;border-radius:99px;font-size:12px;color:#fff;background:var(--g)}.kpi .badge{color:#fff;font-size:12px}.badge.level_1{background:var(--o)}.badge.level_2{background:var(--r)}
table{border-collapse:collapse;width:100%;font-size:13px}th,td{text-align:left;padding:6px 8px;border-bottom:1px solid var(--line)}th{color:var(--mute);font-weight:600}
.vide{color:var(--mute);padding:30px;text-align:center}.note{color:var(--mute);font-size:13px;margin:6px 0 14px}
canvas{max-height:320px}
</style></head><body>
<header><h1>Météo – tableau de bord global</h1><label>Ville <select id="ville"></select></label><small id="maj"></small></header>
<nav id="tabs"></nav><main id="vue"></main>
<script>
const DATA = __DATA__;
const MOIS = ["Jan","Fév","Mar","Avr","Mai","Juin","Juil","Août","Sep","Oct","Nov","Déc"];
const COULEURS = ["#2b6cb0","#dd6b20","#2f855a","#805ad5","#c53030","#b7791f","#319795","#d53f8c"];
const ONGLETS = {temps:"Temps réel", histo:"Historique", saison:"Profils saisonniers", compare:"Comparaisons", anom:"Anomalies"};
let onglet = (location.hash||"#temps").slice(1); if(!ONGLETS[onglet]) onglet="temps";
let charts = [];
const $ = s => document.querySelector(s);
const nom = v => v.city+" ("+v.country+")";
const cle = v => v.country+"|"+v.city;
function courant(){ return DATA.cities.find(v=>cle(v)===$("#ville").value) || DATA.cities[0]; }
function vide(msg){ return `<div class="card vide">${msg}</div>`; }
function carte(titre, id, note){ return `<div class="card"><h2>${titre}</h2>${note?`<div class="note">${note}</div>`:""}<canvas id="${id}"></canvas></div>`; }
function graphe(id, config){ const c=new Chart(document.getElementById(id), config); charts.push(c); }
function opts(yTitre){ return {responsive:true,interaction:{mode:"index",intersect:false},scales:{y:{title:{display:!!yTitre,text:yTitre}},x:{ticks:{maxTicksLimit:12}}},plugins:{legend:{position:"bottom"}}}; }
function ligne(label,data,i,extra){ return Object.assign({label,data,borderColor:COULEURS[i%8],backgroundColor:COULEURS[i%8]+"33",pointRadius:2,tension:.25,spanGaps:true},extra||{}); }
function badge(l){ return `<span class="badge ${l}">${(l||"?").replace("level_","niveau ")}</span>`; }
function tableau(cols, lignes){ return `<table><tr>${cols.map(c=>`<th>${c[0]}</th>`).join("")}</tr>${lignes.map(l=>`<tr>${cols.map(c=>`<td>${c[1](l)??"–"}</td>`).join("")}</tr>`).join("")}</table>`; }
const nb = (x,d=1)=> x==null? "–" : Number(x).toFixed(d);

function vueTemps(v){
  const m = v.realtime; if(!m.length) return vide("Aucune mesure temps réel pour "+nom(v)+" : lancer current_weather.py, spark_transform.py et hdfs_sink.py.");
  const d = m[m.length-1];
  const lv = k => m.filter(x=>x[k]==="level_1").length+"/"+m.filter(x=>x[k]==="level_2").length;
  $("#vue").innerHTML = `<div class="kpis">
    <div class="kpi"><span>Température</span><b>${nb(d.temperature)} °C</b>${badge(d.heat_alert_level)}</div>
    <div class="kpi"><span>Vent</span><b>${nb(d.windspeed)} m/s</b>${badge(d.wind_alert_level)}</div>
    <div class="kpi"><span>Dernière mesure</span><b style="font-size:16px">${(d.event_time||"").replace("T"," ").slice(0,16)}</b><span>${m.length} mesures</span></div>
    <div class="kpi"><span>Alertes vent niv.1/niv.2</span><b>${lv("wind_alert_level")}</b></div>
    <div class="kpi"><span>Alertes chaleur niv.1/niv.2</span><b>${lv("heat_alert_level")}</b></div></div>
    <div class="grid">${carte("Température (°C)","c1")}${carte("Vitesse du vent (m/s)","c2")}${carte("Alertes par niveau","c3","Nombre de mesures par niveau")}</div>`;
  const x = m.map(r=>(r.event_time||"").replace("T"," ").slice(5,16));
  graphe("c1",{type:"line",data:{labels:x,datasets:[ligne("Température",m.map(r=>r.temperature),0)]},options:opts("°C")});
  graphe("c2",{type:"line",data:{labels:x,datasets:[ligne("Vent",m.map(r=>r.windspeed),1)]},options:opts("m/s")});
  const niv=["level_0","level_1","level_2"];
  graphe("c3",{type:"bar",data:{labels:["niveau 0","niveau 1","niveau 2"],datasets:[
    {label:"Vent",data:niv.map(n=>m.filter(r=>r.wind_alert_level===n).length),backgroundColor:COULEURS[0]},
    {label:"Chaleur",data:niv.map(n=>m.filter(r=>r.heat_alert_level===n).length),backgroundColor:COULEURS[1]}]},options:opts("mesures")});
}

function vueHisto(v){
  if(!v.monthly.length) return $("#vue").innerHTML = vide("Pas d'historique pour "+nom(v)+" : lancer history_producer.py puis history_to_hdfs.py.");
  const x=v.monthly.map(r=>r.mois), r=v.records;
  let rec="";
  if(r) rec = `<div class="card"><h2>Records (ex. 10)</h2>${tableau([["Record",a=>a[0]],["Valeur",a=>a[1]],["Date",a=>a[2]]],[
    ["Jour le plus chaud",nb(r.temp_max_record)+" °C",r.jour_plus_chaud],["Jour le plus froid",nb(r.temp_min_record)+" °C",r.jour_plus_froid],
    ["Rafale maximale",nb(r.rafale_max)+" m/s",r.jour_rafale_max],["Période la plus pluvieuse (7 j)",nb(r.pluie_7j_mm)+" mm",(r.debut_periode_pluvieuse||"?")+" → "+(r.fin_periode_pluvieuse||"?")]])}</div>`;
  $("#vue").innerHTML=`<div class="grid">${carte("Température moyenne mensuelle (°C)","h1","Moyenne des températures moyennes journalières, par mois")}${carte("Vent moyen mensuel (m/s) et rafale max","h2")}${carte("Précipitations mensuelles (mm)","h3")}${rec}</div>`;
  graphe("h1",{type:"line",data:{labels:x,datasets:[ligne("Température moyenne",v.monthly.map(r=>r.temp_mean),0),ligne("Température max",v.monthly.map(r=>r.temp_max),4,{borderDash:[4,4]})]},options:opts("°C")});
  graphe("h2",{type:"line",data:{labels:x,datasets:[ligne("Vent moyen",v.monthly.map(r=>r.wind_mean),1),ligne("Rafale max",v.monthly.map(r=>r.gust_max),3,{borderDash:[4,4]})]},options:opts("m/s")});
  graphe("h3",{type:"bar",data:{labels:x,datasets:[{label:"Précipitations",data:v.monthly.map(r=>r.precip),backgroundColor:COULEURS[0]}]},options:opts("mm")});
}

function vueSaison(v){
  const p = v.enriched.length? v.enriched : v.profile;
  if(!p.length) return $("#vue").innerHTML = vide("Pas de profil saisonnier pour "+nom(v)+" : lancer spark_seasonal.py (ex. 11) puis spark_profile_enriched.py (ex. 12).");
  const e = v.enriched.length>0, val=v.validation;
  const note = e ? (val? (val.valid?"✔ Profil validé (12 mois, valeurs plausibles).":"⚠ Problèmes : "+val.issues.join(" ; ")) : "") : "Profil de base (ex. 11). Lancer l'ex. 12 pour la version enrichie.";
  $("#vue").innerHTML=`<div class="note">${note}</div><div class="grid">${carte("Température moyenne par mois (°C)","s1",e?"Bande = quartiles 25–75 %":"")}${carte("Vent moyen par mois (m/s)","s2")}${carte("Probabilité d'alerte par mois","s3","Part des jours avec alerte vent ou chaleur")}</div>
   <div class="card" style="margin-top:16px"><h2>Profil détaillé</h2>${tableau([["Mois",r=>MOIS[r.month-1]],["Temp. moy.",r=>nb(r.temp_mean)],["Vent moy.",r=>nb(r.wind_mean)],["P(alerte)",r=>nb(r.alert_probability*100,0)+" %"],...(e?[["Écart-type T",r=>nb(r.temp_std)],["Médiane T",r=>nb(r.temp_median)],["Valide",r=>r.valid?"✔":"⚠ "+(r.issues||"")]]:[])],p)}</div>`;
  const x=p.map(r=>MOIS[r.month-1]); const ds=[ligne("Température moyenne",p.map(r=>r.temp_mean),0)];
  if(e){ ds.unshift(ligne("Q25",p.map(r=>r.temp_q25),0,{borderWidth:0,pointRadius:0}),ligne("Q75",p.map(r=>r.temp_q75),0,{borderWidth:0,pointRadius:0,fill:"-1"})); }
  graphe("s1",{type:"line",data:{labels:x,datasets:ds},options:Object.assign(opts("°C"),{plugins:{legend:{display:false}}})});
  graphe("s2",{type:"line",data:{labels:x,datasets:[ligne("Vent moyen",p.map(r=>r.wind_mean),1)]},options:opts("m/s")});
  graphe("s3",{type:"bar",data:{labels:x,datasets:[{label:"Alerte",data:p.map(r=>r.alert_probability),backgroundColor:COULEURS[4]},{label:"dont vent",data:p.map(r=>r.wind_alert_probability),backgroundColor:COULEURS[0]},{label:"dont chaleur",data:p.map(r=>r.heat_alert_probability),backgroundColor:COULEURS[1]}]},options:opts("probabilité")});
}

function vueCompare(){
  const vs = DATA.cities.filter(v=>v.profile.length||v.enriched.length);
  if(vs.length<1) return $("#vue").innerHTML = vide("Aucun profil à comparer : produire des profils saisonniers pour au moins deux villes (history_producer.py puis spark_seasonal.py).");
  const prof=v=>v.enriched.length?v.enriched:v.profile;
  $("#vue").innerHTML=`<div class="grid">${carte("Température moyenne mensuelle (°C)","k1")}${carte("Vent moyen mensuel (m/s)","k2")}${carte("Probabilité d'alerte par mois","k3")}</div>
  <div class="card" style="margin-top:16px"><h2>Records par ville</h2>${tableau([["Ville",v=>nom(v)],["Plus chaud",v=>v.records?nb(v.records.temp_max_record)+" °C ("+v.records.jour_plus_chaud+")":"–"],["Plus froid",v=>v.records?nb(v.records.temp_min_record)+" °C ("+v.records.jour_plus_froid+")":"–"],["Rafale max",v=>v.records?nb(v.records.rafale_max)+" m/s":"–"],["Pluie 7 j",v=>v.records?nb(v.records.pluie_7j_mm)+" mm":"–"]],DATA.cities)}</div>`;
  const par=(k,t)=>({type:t||"line",data:{labels:MOIS,datasets:vs.map((v,i)=>{const d=MOIS.map((_,m)=>{const r=prof(v).find(x=>x.month===m+1);return r?r[k]:null;});return t==="bar"?{label:nom(v),data:d,backgroundColor:COULEURS[i%8]}:ligne(nom(v),d,i);})},options:opts()});
  graphe("k1",par("temp_mean")); graphe("k2",par("wind_mean")); graphe("k3",par("alert_probability","bar"));
}

function vueAnom(v){
  const a=v.anomalies;
  if(!a.length) return $("#vue").innerHTML = vide("Aucune anomalie enregistrée pour "+nom(v)+" (ex. 13 : spark_anomalies.py + hdfs_anomalies_sink.py, avec des profils saisonniers prêts).");
  const types={}; a.forEach(x=>types[x.anomaly_type]=(types[x.anomaly_type]||0)+1);
  $("#vue").innerHTML=`<div class="kpis"><div class="kpi"><span>Anomalies</span><b>${a.length}</b></div>${Object.entries(types).map(([t,n])=>`<div class="kpi"><span>${t}</span><b>${n}</b></div>`).join("")}</div>
  <div class="grid">${carte("Anomalies par type","a1")}${carte("Observé vs attendu (température)","a2")}</div>
  <div class="card" style="margin-top:16px"><h2>Dernières anomalies</h2>${tableau([["Date",r=>(r.event_time||"").replace("T"," ").slice(0,16)],["Variable",r=>r.variable],["Type",r=>r.anomaly_type],["Observé",r=>nb(r.observed_value,2)],["Attendu",r=>nb(r.expected_value,2)]],a.slice(-40).reverse())}</div>`;
  graphe("a1",{type:"bar",data:{labels:Object.keys(types),datasets:[{label:"Nombre",data:Object.values(types),backgroundColor:COULEURS[4]}]},options:opts("nombre")});
  const t=a.filter(x=>x.variable==="temperature");
  graphe("a2",{type:"line",data:{labels:t.map(r=>(r.event_time||"").replace("T"," ").slice(5,16)),datasets:[ligne("Observé",t.map(r=>r.observed_value),4),ligne("Attendu",t.map(r=>r.expected_value),0,{borderDash:[4,4]})]},options:opts("°C")});
}

function rendre(){
  charts.forEach(c=>c.destroy()); charts=[];
  document.querySelectorAll("#tabs button").forEach(b=>b.classList.toggle("on",b.dataset.t===onglet));
  const v=courant(); if(!v) return $("#vue").innerHTML=vide("Aucune donnée dans HDFS (/hdfs-data). Lancer d'abord le producteur et hdfs_sink.py.");
  $("#ville").style.visibility = onglet==="compare"?"hidden":"visible";
  ({temps:vueTemps,histo:vueHisto,saison:vueSaison,compare:vueCompare,anom:vueAnom})[onglet](v);
}
$("#maj").textContent="Données lues le "+DATA.generated;
$("#ville").innerHTML=DATA.cities.map(v=>`<option value="${cle(v)}">${nom(v)}</option>`).join("");
const savedVille=(()=>{try{return localStorage.getItem("ville")}catch(e){return null}})(); if(savedVille && DATA.cities.some(v=>cle(v)===savedVille)) $("#ville").value=savedVille;
$("#ville").onchange=()=>{try{localStorage.setItem("ville",$("#ville").value)}catch(e){} rendre();};
$("#tabs").innerHTML=Object.entries(ONGLETS).map(([k,t])=>`<button data-t="${k}">${t}</button>`).join("");
document.querySelectorAll("#tabs button").forEach(b=>b.onclick=()=>{onglet=b.dataset.t;location.hash=onglet;rendre();});
rendre();
</script></body></html>"""


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--watch", type=int, default=0, help="régénère toutes les N secondes")
    a = p.parse_args()
    while True:
        chemin, d = generer(a.watch or None)
        print(f"{chemin} : {len(d['cities'])} ville(s) ({d['generated']})", flush=True)
        if not a.watch:
            break
        time.sleep(a.watch)
