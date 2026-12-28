// Playwright (CI): live data + incident flow
const {test,expect}=require('@playwright/test');
test('live pipeline + canary',async({request})=>{
 const live=await (await request.get('/api/live')).json();
 expect(live.sources['open-meteo']).toBe('live');
 const canary=await (await request.post('/incident/trigger',{data:{kind:'canary'}})).json();
 expect(['promoted','rolled-back']).toContain(canary.status);
});
