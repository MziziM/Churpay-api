import sys,zipfile,xml.etree.ElementTree as E
src,dst=sys.argv[1:]
with zipfile.ZipFile(src) as a,zipfile.ZipFile(dst,'w',zipfile.ZIP_DEFLATED) as b:
 for item in a.infolist():
  n=item.filename
  if n.startswith(('ppt/notesSlides/','ppt/notesMasters/')):continue
  data=a.read(n)
  if n.endswith('.rels') or n in ('[Content_Types].xml','ppt/presentation.xml'):
   root=E.fromstring(data)
   for parent in root.iter():
    for child in list(parent):
     attrs=child.attrib
     if ('notesSlide' in attrs.get('Type','') or 'notesMaster' in attrs.get('Type','') or '/ppt/notesSlides/' in attrs.get('PartName','') or '/ppt/notesMasters/' in attrs.get('PartName','') or child.tag.endswith('notesMasterIdLst')):parent.remove(child)
   if n=='[Content_Types].xml': E.register_namespace('', 'http://schemas.openxmlformats.org/package/2006/content-types')
   data=E.tostring(root,encoding='utf-8',xml_declaration=True)
  b.writestr(item,data)
