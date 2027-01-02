# имитация Kaspi: 3 заказа; /ctl меняет состояние
import json,re,time,sys
from http.server import *
from urllib.parse import *
now=int(time.time()*1000)
def o(i,c,sku,q,pt="Shop_PP1"): return dict(id=i,code=c,status="APPROVED_BY_BANK",state="NEW",pt=pt,sku=sku,q=q)
O={x['id']:x for x in [o("b1=","1001","SKU1",2),o("b2=","1002","NOPE",1),o("b3=","1003","SKU2",100000)]}
posts=[];S={"lose":1,"down":0}
def j(x): return dict(type="orders",id=x['id'],attributes=dict(code=x['code'],status=x['status'],state=x['state'],pickupPointId=x['pt'],creationDate=now,totalPrice=2000))
class H(BaseHTTPRequestHandler):
  def log_message(s,*a):pass
  def out(s,c,d):
    b=json.dumps(d).encode();s.send_response(c);s.send_header("Content-Length",len(b));s.end_headers();s.wfile.write(b)
  def do_GET(s):
    u=urlparse(s.path);q={k:v[0] for k,v in parse_qs(u.query).items()};p=unquote(u.path)
    if p=="/log": return s.out(200,posts)
    if p=="/ctl":
      if 'id' in q: O[q['id']].update(status=q['status'],state=q['state'])
      if 'down' in q:S['down']=int(q['down'])
      return s.out(200,{})
    if s.headers.get("X-Auth-Token")!="test-token": return s.out(401,{})
    if p=="/shop/api/v2/orders":
      if 'filter[orders][code]' in q: d=[j(x) for x in O.values() if x['code']==q['filter[orders][code]']]
      else:
        assert q['filter[orders][creationDate][$ge]']<q['filter[orders][creationDate][$le]'] and int(q['filter[orders][creationDate][$le]'])>=now-5000
        d=[j(x) for x in O.values() if x['state']==q['filter[orders][state]']]
      return s.out(200,dict(data=d,meta=dict(pageCount=1,totalCount=len(d))))
    m=re.match(r"/shop/api/v2/orders/(.+)/entries",p)
    if m: x=O[m[1]];return s.out(200,dict(data=[dict(id="e"+x['id'],attributes=dict(quantity=x['q'],totalPrice=1000*x['q']),relationships=dict(product=dict(data=dict(id="m"+x['id']))))]))
    m=re.match(r"/shop/api/v2/masterproducts/m(.+)/merchantProduct",p)
    if m: return s.out(200,dict(data=dict(attributes=dict(code=O[m[1]]['sku'],name="n"))))
    s.out(404,{})
  def do_POST(s):
    b=json.loads(s.rfile.read(int(s.headers['Content-Length'])))['data'];posts.append([b['attributes'],time.time()])
    if S['down']: return s.out(503,{"e":"down"})
    O[b['id']].update(status=b['attributes']['status'])
    if S['lose']: S['lose']=0; s.connection.close(); return   # принято, ответ потерян
    s.out(200,dict(data=b))
ThreadingHTTPServer(("127.0.0.1",9911),H).serve_forever()
