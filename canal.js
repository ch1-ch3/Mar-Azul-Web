/* Canal de la demostración: une la página del cliente con el panel de pedidos.
   Usa dos servidores públicos de prueba (MQTT) a la vez, por si uno falla. Todo viaja cifrado
   con el código del QR, así que en el medio no se puede leer. Es solo para mostrar: la versión
   definitiva necesita un servidor propio con contraseña. */
window.abrirCanal = async (codigo, soy, alRecibir, alEstado) => {
  const SERVIDORES = ["wss://broker.emqx.io:8084/mqtt", "wss://broker.hivemq.com:8884/mqtt"];
  const te = new TextEncoder(), td = new TextDecoder();
  const huella = async t => new Uint8Array(await crypto.subtle.digest("SHA-256", te.encode(t + codigo)));
  const tema = "demo/" + [...(await huella("tema:")).slice(0,16)].map(b => b.toString(16).padStart(2,"0")).join("");
  const clave = await crypto.subtle.importKey("raw", await huella("clave:"), "AES-GCM", false, ["encrypt","decrypt"]);

  const texto = s => { const b = te.encode(s); return [b.length >> 8, b.length & 255, ...b]; };
  const paquete = (tipo, cuerpo) => { const largo = []; let n = cuerpo.length;
    do { let b = n % 128; n = n >> 7; if (n) b |= 128; largo.push(b); } while (n);
    return new Uint8Array([tipo, ...largo, ...cuerpo]); };

  const lineas = SERVIDORES.map(url => ({url, ws:null, lista:false, visto:0, espera:1000}));
  const avisar = () => alEstado?.(lineas.some(l => l.lista));

  async function llego(datos) {
    try {
      const m = JSON.parse(td.decode(await crypto.subtle.decrypt({name:"AES-GCM", iv:datos.slice(0,12)}, clave, datos.slice(12))));
      if (m.de !== soy) alRecibir(m);
    } catch { /* mensaje ajeno o dañado: se ignora */ }
  }
  function conectar(l) {
    let ws, resto = new Uint8Array(0);
    try { ws = new WebSocket(l.url, "mqtt"); } catch { return; }
    l.ws = ws; l.visto = Date.now(); ws.binaryType = "arraybuffer";
    ws.onopen = () => ws.send(paquete(0x10, [...texto("MQTT"), 4, 2, 0, 60, ...texto("d" + crypto.getRandomValues(new Uint32Array(2)).join(""))]));
    ws.onmessage = e => {
      l.visto = Date.now();
      const nuevo = new Uint8Array(e.data), b = new Uint8Array(resto.length + nuevo.length); b.set(resto); b.set(nuevo, resto.length);
      let i = 0;
      while (i + 2 <= b.length) {
        let largo = 0, k = 0, j = i + 1, byte;
        do { if (j >= b.length) { resto = b.slice(i); return; } byte = b[j++]; largo += (byte & 127) << (7*k++); } while (byte & 128);
        if (j + largo > b.length) break;
        const tipo = b[i] >> 4, cuerpo = b.slice(j, j + largo); i = j + largo;
        if (tipo === 2) { if (cuerpo[1] === 0) ws.send(paquete(0x82, [0, 1, ...texto(tema), 0])); else ws.close(); }
        else if (tipo === 9) { l.lista = true; l.espera = 1000; avisar(); }
        else if (tipo === 3) llego(cuerpo.slice(2 + (cuerpo[0] << 8 | cuerpo[1])));
      }
      resto = b.slice(i);
    };
    ws.onclose = () => { if (l.ws !== ws) return; l.lista = false; l.ws = null; avisar(); setTimeout(() => { if (!l.ws) conectar(l); }, l.espera); l.espera = Math.min(15000, l.espera*2); };
  }
  const soltar = l => { const v = l.ws; l.ws = null; l.lista = false; try { v?.close(); } catch {} l.espera = 1000; conectar(l); avisar(); };
  const latir = () => lineas.forEach(l => { if (l.lista && l.ws?.readyState === 1) l.ws.send(paquete(0xC0, [])); });
  setInterval(() => { lineas.forEach(l => { if (l.ws && Date.now() - l.visto > 40000) soltar(l); }); latir(); }, 15000);
  // Al volver de pantalla bloqueada la conexión puede estar muerta sin avisar.
  document.addEventListener("visibilitychange", () => { if (document.hidden) return; const t = Date.now(); latir();
    setTimeout(() => lineas.forEach(l => { if (l.visto < t) soltar(l); }), 2500); });
  addEventListener("online", () => lineas.forEach(soltar));
  lineas.forEach(conectar);

  return async m => {
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const c = new Uint8Array(await crypto.subtle.encrypt({name:"AES-GCM", iv}, clave, te.encode(JSON.stringify({...m, de:soy}))));
    const p = paquete(0x30, [...texto(tema), ...iv, ...c]);
    let salio = false; lineas.forEach(l => { if (l.lista && l.ws?.readyState === 1) { l.ws.send(p); salio = true; } });
    return salio;
  };
};
